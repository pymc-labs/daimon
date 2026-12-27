"""Which connections an agent may use in a turn. The numbers are the claims each test guards."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from daimon.core import agent_ownership
from daimon.core._models import TaskContinuation, Watch, WatchFiring, WebPerson
from daimon.core.call_place import CallPlace, of_turn
from daimon.core.channel_audience import ChannelAudience
from daimon.core.config import DoorSettings, HubSettings, Settings
from daimon.core.connections import agent_use as rule
from daimon.core.connections.agent_use import AgentTurn, AgentUse, Room, RoomKind
from daimon.core.connections.model import Person, Reach, Refused
from daimon.core.connections.requests import forget_left
from daimon.core.door_selection import tool_fit
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.place_decision import (
    Destination,
    History,
    Incomplete,
    Off,
    OpenSpace,
    Operation,
    Placed,
    PlaceDecision,
    Release,
    Unplaced,
    Unreadable,
)
from daimon.core.purge import purge_account
from daimon.core.spaces import WORKSPACE
from daimon.core.stores import agent_owners, connection_consents, connector_tokens, web_roles
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import get_account, set_role
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.connections import ShareRow, SignIn
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.platform_names import ChannelSighting, upsert_channel_names
from daimon.core.stores.shared_channels import mark_channel_shared
from daimon.core.stores.turn_origins import create_origin
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_task_continuation,
    make_tenant,
    make_web_person,
    mark_principal_foreign,
)
from daimon.testing.shared_helpers import settings as make_settings
from pydantic import HttpUrl, SecretStr
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .support import connection, share

Sessions = async_sessionmaker[AsyncSession]
HERE, ELSEWHERE = uuid.uuid4(), uuid.uuid4()
AGENT = "agent_01Helper"
OPERATION = Operation("", "reports", "", listing=True)


def _reach(*shares: ShareRow, sign_in: SignIn = "key", **fields: object) -> Reach:
    conn = connection(sign_in=sign_in, **fields)
    return Reach(conn, tester=not shares, shares=shares)


EVERYONE, THIS_SPACE = share("everyone"), share("space", HERE)
ROOMS: tuple[RoomKind, ...] = ("private", "space", "open", "outsiders", "unreadable")
SOME = ("run", "press", "press", "channel", "never")
EVERYBODY = ("run", "run", "run", "switch", "switch")
OF_THE_SPACE = ("run", "run", "press", "never", "never")


@pytest.mark.parametrize(
    ("reach", "answers"),
    [
        (_reach(), SOME),
        (_reach(share("person")), SOME),
        (_reach(THIS_SPACE), OF_THE_SPACE),
        (_reach(share("space", ELSEWHERE)), SOME),
        (_reach(EVERYONE), EVERYBODY),
        (_reach(share("person"), THIS_SPACE), OF_THE_SPACE),
        (_reach(EVERYONE, THIS_SPACE, sign_in="person"), EVERYBODY),
        (_reach(sign_in="signed"), SOME),
    ],
    ids=[
        "only me", "named people", "that Space", "another Space", "everyone", "two shares",
        "everyone, own sign-in", "only me, signed",
    ],
)  # fmt: skip
def test_every_connection_in_every_room(reach: Reach, answers: tuple[str, ...]) -> None:
    """The widest share decides, and whose account it uses does not. A Space's connection is
    `some` in a room that is not that Space's, but for a press, which a room outsiders read
    never offers."""
    rooms = [Room(kind, HERE if kind != "private" else None) for kind in ROOMS]
    assert tuple(rule.ROOM_RULE[rule.who_has(reach, room)][room.kind] for room in rooms) == answers


@pytest.mark.parametrize(
    ("reach", "asks", "asks_of_a_member_s_agent"),
    [
        (_reach(EVERYONE), False, False),
        (_reach(THIS_SPACE), False, True),
        (_reach(share("person")), False, True),
        (_reach(), True, True),
        (_reach(EVERYONE, sign_in="person"), True, True),
        (_reach(THIS_SPACE, sign_in="signed", answers_per_person=True), True, True),
        (_reach(EVERYONE, sign_in="signed"), False, False),
    ],
)
def test_what_needs_the_person_s_yes(
    reach: Reach, asks: bool, asks_of_a_member_s_agent: bool
) -> None:
    """`shared_by_changers` is False where a member who can change the agent does not reach it."""
    assert rule.asks_first(reach, shared_by_changers=True) is asks
    assert rule.asks_first(reach, shared_by_changers=False) is asks_of_a_member_s_agent


NORTH = OpenSpace("north", ("reports",))
ROOM = CallPlace(
    uuid.uuid4(), "turn", "discord", "channel", uuid.uuid4(), "u1", "100", attended=True
)


DM = replace(ROOM, kind="dm", room_id=None)


def _placed(**change: Any) -> Placed:
    placed = Placed(
        ROOM, OPERATION, "space", Destination("discord", "channel", "100", None, False), None,
        (NORTH,), History((), (), ()), "team", Incomplete(""), None, (), Release(1, 1), "",
        standing="member", all_readers_internal=True,
    )  # fmt: skip
    return replace(placed, **change)


def _audience(*, contained: bool, known: bool) -> ChannelAudience:
    return ChannelAudience(contained=contained, known=known, narrow=False, source="facts")


OPEN = _audience(contained=False, known=False)
OFF = Off(ROOM, OPERATION)


@pytest.mark.parametrize(
    ("place", "audience", "decision", "kind"),
    [
        (DM, None, None, "private"),
        (replace(DM, kind="web", platform="web"), None, None, "private"),
        (replace(DM, held="100"), None, None, "outsiders"),
        (CallPlace.unknown(uuid.uuid4()), None, OFF, "unreadable"),
        (ROOM, None, OFF, "unreadable"),
        (ROOM, OPEN, None, "unreadable"),
        (ROOM, OPEN, Unreadable(ROOM, OPERATION, "switch", retryable=True), "unreadable"),
        (ROOM, _audience(contained=True, known=False), _placed(), "unreadable"),
        (ROOM, _audience(contained=True, known=True), _placed(), "outsiders"),
        (ROOM, OPEN, OFF, "open"),
        (ROOM, OPEN, Unplaced(ROOM, OPERATION, "", False, ()), "open"),
        (ROOM, OPEN, _placed(), "space"),
        (ROOM, OPEN, _placed(spaces=(OpenSpace("gone", ()),)), "open"),
    ],
)
def test_who_reads_the_room(
    place: CallPlace, audience: ChannelAudience | None, decision: PlaceDecision | None, kind: str
) -> None:
    """Claim 8: a room nobody can read about is never open."""
    room = rule.room_of(place, audience, decision, {"north": HERE})
    assert room == Room(kind, HERE if kind == "space" else None)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "decision",
    [
        _placed(classification="outside"),
        _placed(standing="guest"),
        _placed(all_readers_internal=False),
        _placed(spaces=()),
        _placed(spaces=(NORTH, NORTH)),
        _placed(spaces=(OpenSpace(WORKSPACE, ()),)),
    ],
)
def test_a_room_is_a_space_only_where_its_members_alone_read(decision: PlaceDecision) -> None:
    """Guests may read a room that fits a Space, and a share with it is for its members."""
    assert rule.room_of(ROOM, OPEN, decision, {"north": HERE}) == Room("open")


RUN = replace(ROOM, entry="routine", attended=False, thread_id=None)
GUESTS = _placed(all_readers_internal=False, fits=True, thread_confirmed=True)


@pytest.mark.parametrize(
    ("decision", "held", "named"),
    [
        (GUESTS, False, True),
        (GUESTS, True, False),
        (_placed(fits=True, thread_confirmed=True), False, False),
        (replace(GUESTS, room_claim="contained"), True, False),
        (replace(GUESTS, standing="guest"), False, False),
        (replace(GUESTS, fits=False), False, False),
        (replace(GUESTS, thread_confirmed=False), False, False),
        (replace(GUESTS, thread_confirmed=False, caller=RUN), False, True),
        (replace(GUESTS, thread_confirmed=False, caller=RUN, fits=False), False, False),
        (replace(GUESTS, spaces=(NORTH, NORTH)), False, False),
        (replace(GUESTS, spaces=(OpenSpace("gone", ()),)), False, False),
        (Unplaced(ROOM, OPERATION, "", False, ()), True, False),
    ],
    ids=[
        "guests read it", "guests read it, held", "members alone", "contained", "a guest asks",
        "does not fit", "thread not confirmed", "a routine", "a routine, does not fit", "two Spaces", "Space gone", "no place",
    ],
)  # fmt: skip
def test_a_room_guests_read_names_its_space_apart(
    decision: PlaceDecision, held: bool, named: bool
) -> None:
    """The Space is in a field of its own, so what everyone else may do there stays the same."""
    audience = _audience(contained=True, known=True) if held else OPEN
    room = rule.room_of(ROOM, audience, decision, {"north": HERE})
    assert room.reading_space_id == (HERE if named else None)
    if named:
        assert (room.kind, room.space_id) == ("open", None)


def test_a_turn_runs_only_for_the_person_of_its_place() -> None:
    """Claim 1: not the agent's owner, the session's owner or an earlier asker; and a yes is
    only read where that person is there."""
    assert ROOM.person is not None
    person = Person(ROOM.tenant_id, ROOM.person, "discord", "u1")
    turn = AgentTurn(ROOM, AGENT, person, "t", asked=True)
    assert turn.consent(Room("open")) is not None and turn.asks, "the asker is"
    for change in ({"person": uuid.uuid4()}, {"person": None}, {"tenant_id": uuid.uuid4()}):
        with pytest.raises(ValueError, match="only for the person"):
            AgentTurn(replace(ROOM, **change), AGENT, person)
    for change in ({"entry": "routine"}, {"entry": "handle"}):
        with pytest.raises(ValueError, match="a day's yes"):
            AgentTurn(replace(ROOM, **change), AGENT, person, "t")
    with pytest.raises(ValueError, match="a day's yes"):
        AgentTurn(ROOM, AGENT, person, "t", common=True)
    for nobody_there in (replace(turn, conversation=""), replace(turn, asked=False)):
        assert not nobody_there.asks
        with pytest.raises(ValueError, match="own turn"):
            replace(nobody_there, own=True)


@pytest.mark.parametrize(
    ("agent", "kind", "step", "where", "runs"),
    [
        ("agent_01Helper", "channel", "live", "step", {"look", "move"}),
        ("agent_01Helper", "thread", "test", "run", {"look"}),
        ("agent_01Helper", "dm", "live", "nowhere", set[str]()),
        ("agent_01Helper", "dm", None, "run", {"look"}),
        ("dm_agent_helper", "channel", "live", "step", {"look", "move"}),
        ("dm_agent_helper", "channel", "test", "run", {"look"}),
        ("dm_agent_helper", "channel", None, "run", {"look"}),
        ("dm_agent_helper", "dm", None, "nowhere", set[str]()),
        ("sh_agent_helper", "channel", "live", "nowhere", set[str]()),
        ("sh_agent_helper", "channel", "test", "nowhere", set[str]()),
        ("sh_agent_helper", "channel", None, "nowhere", set[str]()),
    ],
)
def test_what_a_run_nobody_attends_may_use_of_a_data_server(
    agent: str, kind: Any, step: Any, where: str, runs: set[str]
) -> None:
    """Only a live workflow step in a Discord room may be let to change anything."""
    kinds = {"look": "read", "move": "write", "pay": "needs_a_person"}
    door = DoorSettings.model_validate({"tools": list(kinds.items())})
    routine = None if step else uuid.uuid4()
    place = replace(ROOM, entry="routine", kind=kind, attended=False, routine_id=routine)
    turn = AgentTurn(place, agent, None, step=step)
    assert turn.where == where
    assert {tool for tool in kinds if tool_fit(door, tool, turn.where) == "runs"} == runs


def coding_tools_sign_in() -> Settings:
    """A Daimon that coding tools sign in to with Discord."""
    hub = HubSettings(
        public_url=HttpUrl("https://daimon.example.com"),
        discord_client_id="id",
        discord_client_secret=SecretStr("secret"),
    )
    return make_settings().model_copy(update={"hub": hub})


@dataclass
class World:
    """An asker who added `mine`, with `all` shared with everyone and `named` with them by name;
    `mail` is everyone's too, but each person signs in to it."""

    sessions: Sessions
    tenant: Any
    asker: Any
    ids: dict[str, uuid.UUID]
    platform: str = "discord"
    settings: Settings = field(default_factory=make_settings)

    @property
    def agent_id(self) -> uuid.UUID:
        return derive_agent_uuid(tenant_id=self.tenant.id, ma_agent_id=AGENT)

    @property
    def person(self) -> Person:
        return Person(self.tenant.id, self.asker.id, self.platform, "u1")

    def turn(self, place: CallPlace = DM, *, own: bool = True, **more: Any) -> AgentTurn:
        """A turn the asker began, in their own conversation."""
        place = replace(
            place, tenant_id=self.tenant.id, person=self.asker.id, platform=self.platform
        )
        fields: dict[str, Any] = {"conversation": "t", "asked": True} | more
        fields["own"] = own and fields["asked"]
        return AgentTurn(place, AGENT, self.person, **fields)

    def in_an_app(self, **more: Any) -> AgentTurn:
        """The asker's message through their own app, where no card reaches them."""
        place = replace(DM, entry="handle", kind="personal", room_id=None)
        return self.turn(place, own=False, conversation="", asked=False, **more)

    def run(self, place: CallPlace = DM, **more: Any) -> AgentTurn:
        """A run for the asker that nobody attends."""
        place = replace(place, entry="routine", attended=False)
        return self.turn(place, own=False, conversation="", asked=False, **more)

    async def use(self, turn: AgentTurn | None = None) -> AgentUse | Refused:
        return await rule.agent_use(
            self.sessions, self.settings, turn or self.turn(), now=datetime.now(UTC)
        )

    async def ready(self, turn: AgentTurn | None = None) -> AgentUse:
        found = await self.use(turn)
        assert isinstance(found, AgentUse), found
        return found

    async def set(self, key: str, value: str) -> None:
        agent = key == "agent_connections"
        async with self.sessions.begin() as session:
            await set_feature_value(
                session, tenant_id=self.tenant.id, key=key, value=value, set_by=None,
                target=FeatureTarget("agent", agent_id=AGENT) if agent
                else FeatureTarget("workspace"), surface="cli",
            )  # fmt: skip

    async def allow(self, *keys: str, place: ConsentKey | None = None) -> None:
        """The asker's yes in the conversation `t`, a private chat or not, or in `place`: for each
        connection of `keys`, or for each they have."""
        kinds: tuple[RoomKind, ...] = ("private", "open")
        here = [self.turn().consent(Room(kind)) for kind in kinds]
        async with self.sessions.begin() as session:
            for key in keys or self.ids:
                for consent in [place] if place else here:
                    assert consent is not None
                    await connection_consents.allow(session, consent, self.ids[key])

    async def outside(self, *keys: str, on: bool = True) -> None:
        async with self.sessions.begin() as session:
            for key in keys:
                await store.set_outside(
                    session, tenant_id=self.tenant.id, connection_id=self.ids[key], outside=on
                )

    async def outsiders_read(self, channel: str = "100") -> None:
        async with self.sessions.begin() as s:
            await mark_channel_shared(
                s, tenant_id=self.tenant.id, platform=self.platform, channel_id=channel,
                source="platform",
            )  # fmt: skip


@pytest.fixture
async def world(committing_sessionmaker: Sessions) -> World:
    return await _world(committing_sessionmaker, "discord")


@pytest.fixture(params=["discord", "slack"])
async def any_world(committing_sessionmaker: Sessions, request: pytest.FixtureRequest) -> World:
    return await _world(committing_sessionmaker, request.param)


async def _world(sessions: Sessions, platform: str) -> World:
    committing_sessionmaker = sessions
    async with committing_sessionmaker.begin() as s:
        tenant = await make_tenant(s)
        asker = await make_account(s, tenant=tenant)
        await make_platform_principal(
            s, platform=platform, external_id="u1", tenant=tenant, account=asker
        )
        made = {
            key: await store.create_connection(
                s, tenant_id=tenant.id, key=key, name=key, url=f"https://{key}.example.com/mcp",
                sign_in="person" if key == "mail" else "none", signed_server=None,
                added_by=asker.id if key == "mine" else None,
            )
            for key in ("mine", "all", "named", "mail")
        }  # fmt: skip
        for key in ("all", "named", "mail"):
            await store.add_share(
                s, tenant_id=tenant.id, connection_id=made[key].id, state="approved",
                audience="person" if key == "named" else "everyone", requested_by=None,
                person_id=asker.id if key == "named" else None,
            )  # fmt: skip
    ids = {key: conn.id for key, conn in made.items()}
    world = World(committing_sessionmaker, tenant, asker, ids, platform)
    await world.set("connections", "on")
    return world


def _keys(use: AgentUse) -> list[str]:
    return sorted(reach.connection.key for reach in use.usable)


def _says(use: AgentUse, key: str) -> str:
    found = use.find(key)
    assert isinstance(found, Refused), f"{key} is usable"
    return found.text


def _open(use: AgentUse) -> bool:
    """Whether the question is answered: `mine` needs it wherever it is asked."""
    return "mine" in _keys(use)


def _unreadable() -> Sessions:
    """A database that cannot be read."""

    def broken() -> AsyncSession:
        raise RuntimeError("database")

    return cast("Sessions", broken)


async def _guest(world: World) -> None:
    """The asker turns out to be of another organisation."""
    async with world.sessions.begin() as s:
        await mark_principal_foreign(s, account_id=world.asker.id)


async def test_before_the_yes_every_name_gets_the_same_answer(world: World) -> None:
    use = await world.ready()
    assert (_keys(use), use.closed) == (["all", "named"], rule.ASK_FIRST), "these need no yes"
    assert {_says(use, key) for key in ("mine", "mail", "nothing")} == {rule.ASK_FIRST}
    await world.allow()
    use = await world.ready()
    assert _keys(use) == ["all", "mail", "mine", "named"]
    assert {r.handle for r in use.usable} == set(_keys(use)), "each goes by its key"
    assert _says(use, "nothing") == rule.ASK_FIRST, "each connection has its own yes"


async def test_a_member_s_agent_asks_before_it_uses_what_its_writer_does_not_have(
    world: World,
) -> None:
    writer = await _own(world, "owner", Role.USER)
    assert _keys(await world.ready()) == ["all"], "its owner could not read `named` themselves"
    async with world.sessions.begin() as s:
        await store.add_share(
            s, tenant_id=world.tenant.id, connection_id=world.ids["named"], audience="person",
            person_id=writer, state="approved", requested_by=None,
        )  # fmt: skip
    assert _keys(await world.ready()) == ["all", "named"]


async def test_a_guest_of_another_organisation_gets_nothing_shared_with_everyone(
    any_world: World,
) -> None:
    """Claim 2 in chat: what is shared with everyone here is the team's, not a guest's."""
    world = any_world
    await world.allow()
    assert "all" in _keys(await world.ready()), "the team asks"
    await _guest(world)
    use = await world.ready()
    assert _keys(use) == ["mine", "named"], "their own and what names them, not the team's"
    assert _says(use, "all") == _says(use, "nothing"), "nor is its name known to them"
    assert rule.named_for_yes(use, "all") == Refused(rule.UNKNOWN), "nor can they be asked"


async def test_a_room_never_names_what_only_the_person_has(any_world: World) -> None:
    """Claim 7: the list, its note and a guess by name say nothing about `mine`. A shared
    channel (a Slack Connect channel on Slack) is read by outsiders."""
    world = any_world
    await world.allow("mail")
    use = await world.ready(world.turn(ROOM))
    assert (_keys(use), use.closed) == (["all", "mail"], rule.ASK_FIRST)
    assert _says(use, "mine") == _says(use, "nothing") == rule.ASK_FIRST
    assert "mine" not in repr(use), "nor does a log line of it"
    await world.outsiders_read()
    use = await world.ready(world.turn(ROOM))
    assert (_keys(use), use.closed) == ([], rule.OUTSIDERS), "people from outside read it"
    await world.outside("all", "mine")
    use = await world.ready(world.turn(ROOM))
    assert _keys(use) == ["all"], "the switch opens what everyone has, and only that"
    assert _says(use, "mine") == _says(use, "nothing") == rule.OUTSIDERS
    use = await world.ready(world.turn(DM))
    assert "named" in _keys(use), "a direct message is private"


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
@pytest.mark.parametrize("kind", [None, "standard", "private", "shared"])
async def test_only_teams_reads_a_rooms_kind(
    committing_sessionmaker: Sessions, platform: str, kind: str | None
) -> None:
    """Claim 7: a Teams channel is open once Teams says it is the team's own. The other chat
    apps say who reads a room their own way, so its kind changes nothing there."""
    world = await _world(committing_sessionmaker, platform)
    async with world.sessions.begin() as session:
        await upsert_channel_names(
            session, tenant_id=world.tenant.id, platform=platform,
            names={"100": ChannelSighting("research", kind=kind)},
        )  # fmt: skip
    use = await world.ready(world.turn(ROOM))
    closed = {None: rule.TRY_AGAIN, "shared": rule.OUTSIDERS}.get(kind, rule.ASK_FIRST)
    assert use.closed == (closed if platform == "teams" else rule.ASK_FIRST)
    assert _keys(use) == (["all"] if use.closed == rule.ASK_FIRST else [])


async def test_a_teams_group_chat_may_have_people_from_outside(
    committing_sessionmaker: Sessions,
) -> None:
    world = await _world(committing_sessionmaker, "teams")
    chat = replace(ROOM, kind="group", room_id="19:abc@thread.v2")
    use = await world.ready(world.turn(chat))
    assert (_keys(use), use.closed) == ([], rule.OUTSIDERS), "no one can say who is in it"
    await world.outside("all")
    assert _keys(await world.ready(world.turn(chat))) == ["all"], "an admin opened it to them"


async def test_a_yes_is_asked_for_one_connection_the_person_has(world: World) -> None:
    """Claim 7: in a room any other name gets one answer; and it is asked only in the person's
    own turn, never where people from outside read."""
    room, private = await world.ready(world.turn(ROOM)), await world.ready()
    for use in (room, private):
        for wanted in ("mine", " MINE ", "https://mine.example.com/mcp/"):
            found = rule.named_for_yes(use, wanted)
            assert isinstance(found, Reach) and found.connection.key == "mine", wanted
    assert rule.named_for_yes(room, "nothing") == Refused(rule.PRIVATE_ONLY)
    assert rule.named_for_yes(private, "nothing") == Refused(rule.UNKNOWN)

    mail = await rule.for_yes(world.sessions, world.turn(), private, "mail")
    assert mail == Refused(rule.SIGN_IN_FIRST), "the sign-in card asks for both"
    await _sign_in(world, datetime.now(UTC))
    assert isinstance(await rule.for_yes(world.sessions, world.turn(), private, "mail"), Reach)

    await world.outsiders_read()
    no_card = {
        rule.OUTSIDERS: world.turn(ROOM),
        rule.YOUR_OWN: world.turn(own=False),
        rule.IN_A_RUN: world.run(task=("routine", "r1")),
    }
    for says, turn in no_card.items():
        use = await world.ready(turn)
        assert rule.named_for_yes(use, "mine") == Refused(says)
        assert rule.named_for_yes(use, "nothing") == Refused(says)


@pytest.mark.parametrize("signs_in", [True, False])
async def test_a_persons_own_app_is_told_what_it_can_do_itself(
    world: World, signs_in: bool
) -> None:
    """There no card reaches them, so asking the agent the same again would change nothing; and
    a sign-in is named only where this Daimon has one. A page someone publishes is asked the
    same way, and is nobody's own app."""
    if signs_in:
        world.settings = coding_tools_sign_in()
    says = rule.IN_AN_APP if signs_in else rule.NO_CARD
    app = await world.ready(world.in_an_app())
    assert (_keys(app), app.closed) == (["all", "named"], says)
    assert _says(app, "mine") == _says(app, "nothing") == says
    page = await world.ready(world.in_an_app(common=True, page="open"))
    assert page.closed == rule.YOUR_OWN


@pytest.mark.parametrize("platform", ["slack", "teams"])
def test_a_sign_in_is_named_only_for_the_chat_platform_that_has_one(platform: str) -> None:
    person = Person(uuid.uuid4(), uuid.uuid4(), platform, "u1")
    place = replace(DM, entry="handle", platform=platform, tenant_id=person.tenant_id,
                    person=person.account_id)  # fmt: skip
    turn = AgentTurn(place, AGENT, person)
    assert rule.ask_in_person(coding_tools_sign_in(), turn) == rule.NO_CARD


async def test_a_room_that_cannot_be_read_is_not_open(world: World) -> None:
    """Mode On with no room facts: only what has the switch on runs."""
    await world.allow()
    await world.allow("mine")
    await world.set("audience_hold", "on")
    use = await world.ready(world.turn(ROOM))
    assert (_keys(use), use.closed) == ([], rule.TRY_AGAIN)
    assert _says(use, "all") == rule.TRY_AGAIN
    await world.outside("all", "mine")
    assert _keys(await world.ready(world.turn(ROOM))) == ["all"]


async def test_a_run_uses_its_owner_s_only_with_a_standing_yes(world: World) -> None:
    """What needs no question runs in it. On and a yes given in a conversation never count."""
    await world.allow()
    await world.allow("mine")
    await world.set("agent_connections", "on")
    run = world.run(task=("routine", "r1"))
    use = await world.ready(run)
    assert (_keys(use), use.closed) == (["all", "named"], rule.IN_A_RUN)
    assert _says(use, "mine") == _says(use, "nothing") == rule.IN_A_RUN
    task = run.standing[0]
    assert task is not None and task.kind == "routine"
    await world.allow("mine", place=task)
    assert _keys(await world.ready(run)) == ["all", "mine", "named"]
    assert not _open(await world.ready(replace(run, task=("routine", "r2")))), "another routine"
    assert not _open(await world.ready(replace(run, task=("watch", "r1")))), "nor a watch"


async def test_with_nobody_known_nothing_runs(world: World) -> None:
    await world.allow()
    nobody = AgentTurn(replace(world.run().place, person=None), AGENT)
    use = await world.ready(nobody)
    assert (_keys(use), use.closed) == ([], rule.NOBODY), "not even what everyone has"


async def test_a_yes_for_one_connection_in_one_conversation_opens_nothing_else(
    world: World,
) -> None:
    """Claim 3: not another connection, thread, person, agent or day; nor `mail`, which
    needs only the question."""
    await world.allow("mine")
    here = world.turn(ROOM)
    assert _keys(await world.ready(here)) == ["all", "mine"], "it is the press, too"
    assert _keys(await world.ready()) == ["all", "mine", "named"]
    assert not _open(await world.ready(replace(here, conversation="other")))
    assert not _open(await world.ready(replace(here, agent_id="agent_other")))
    async with world.sessions.begin() as s:
        other = await make_account(s, tenant=world.tenant)
        await make_platform_principal(
            s, platform="discord", external_id="u9", tenant=world.tenant, account=other
        )
        await store.add_share(
            s, tenant_id=world.tenant.id, connection_id=world.ids["mine"], audience="person",
            person_id=other.id, state="approved", requested_by=None,
        )  # fmt: skip
    person = replace(world.person, account_id=other.id, platform_user_id="u9")
    theirs = replace(here, place=replace(here.place, person=other.id), person=person)
    assert not _open(await world.ready(theirs)), "another person in the same thread"
    tomorrow = datetime.now(UTC) + timedelta(hours=25)
    use = await rule.agent_use(world.sessions, make_settings(), here, now=tomorrow)
    assert isinstance(use, AgentUse) and not _open(use)


async def test_a_private_yes_counts_in_every_private_chat_with_that_agent_and_nowhere_else(
    world: World,
) -> None:
    """It names no conversation and no app, and lasts until they stop it; but a room, a task
    another agent handed over, a run, a shared thread, a page, a person's own client, another
    agent and another connection each still ask."""
    chat = world.turn().consent(Room("private"))
    assert chat is not None and (chat.kind, chat.platform, chat.place_id) == ("private", "", "")
    await world.allow("mail", place=chat)
    await world.set("agent_connections", "ask")
    month = datetime.now(UTC) + timedelta(days=30)

    async def runs(turn: AgentTurn) -> bool:
        use = await rule.agent_use(world.sessions, make_settings(), turn, now=month)
        assert isinstance(use, AgentUse), use
        assert not _open(use), "a yes for one connection is none for another"
        return "mail" in _keys(use)

    on_the_web = replace(DM, platform="web")
    web = replace(world.person, platform="web")
    in_web = replace(on_the_web, tenant_id=world.tenant.id, person=world.asker.id)
    for name, turn in {
        "the chat it was given in": world.turn(),
        "another private chat": world.turn(conversation="other"),
        "the web": AgentTurn(in_web, AGENT, web, "web-2", own=True, asked=True),
        "a timer they set in one": world.turn(own=False, asked=False),
    }.items():
        assert await runs(turn), name

    common = {"own": False, "conversation": "", "common": True}
    handle = replace(DM, entry="handle")
    for name, turn in {
        "a channel": world.turn(ROOM),
        "the same conversation in a channel": world.turn(ROOM, conversation="t"),
        "a private chat held for people outside": world.turn(replace(DM, held="shared")),
        "a task another agent handed over": world.turn(own=False),
        "a turn nobody's message began": world.turn(own=False, asked=False, conversation=""),
        "a routine": world.run(task=("routine", "r1")),
        "a watch": world.run(task=("watch", "w1")),
        "a workflow": world.run(task=("workflow", "f1")),
        "a thread people share": world.turn(**common),
        "a page": world.turn(**common, page="open"),
        "their own client": world.turn(handle, own=False, conversation="", asked=False),
        "another agent": replace(world.turn(), agent_id="agent_other"),
    }.items():
        assert not await runs(turn), name
    async with world.sessions.begin() as s:
        other = await make_account(s, tenant=world.tenant)
        await make_platform_principal(
            s, platform="discord", external_id="u9", tenant=world.tenant, account=other
        )
        await connection_consents.allow(
            s, replace(chat, account_id=other.id, agent_id="agent_other"), world.ids["mail"]
        )
    mine = world.turn()
    person = replace(world.person, account_id=other.id, platform_user_id="u9")
    theirs = replace(mine, place=replace(mine.place, person=other.id), person=person)
    assert not await runs(theirs), "another person, who let another agent"


async def test_a_day_s_yes_from_a_room_is_none_for_a_private_chat(world: World) -> None:
    here = world.turn(ROOM).consent(Room("open"))
    assert here is not None and here.kind == "conversation"
    await world.allow("mine", place=here)
    assert _open(await world.ready(world.turn(ROOM))), "where it was given"
    assert not _open(await world.ready(world.turn(DM))), "even in a conversation of the same id"


async def test_a_private_chat_names_what_waits_and_a_room_does_not(world: World) -> None:
    """A few by name, then how many more; and an agent whose person has none offers one."""
    use = await world.ready()
    assert use.closing == f"These wait for their yes: mail, mine. {rule.ASK_FOR_ONE}"
    room = await world.ready(world.turn(ROOM))
    assert room.closing == rule.ASK_FIRST, "others read it"
    waiting = tuple(_reach(key=f"c{n}") for n in range(8))
    many = replace(use, lacking=waiting)
    assert many.closing == (
        f"These wait for their yes: c0, c1, c2, c3, c4 and 3 more. {rule.ASK_FOR_ONE}"
    )
    first, last = waiting[0], waiting[-1]
    off = replace(first, connection=first.connection.model_copy(update={"paused": True}))
    assert replace(use, lacking=(off, last)).closing == (
        f"These wait for their yes: c7. {rule.ASK_FOR_ONE}"
    ), "a yes opens no paused one"
    assert replace(use, usable=(), lacking=(off,)).closing is None, "they have one, only paused"
    await world.allow()
    assert (await world.ready()).closing is None, "nothing waits"

    async with world.sessions.begin() as s:
        for connection_id in world.ids.values():
            await store.delete_connection(s, tenant_id=world.tenant.id, connection_id=connection_id)
    assert (await world.ready()).closing == rule.OFFER_ONE
    assert (await world.ready(world.turn(ROOM))).closing == rule.ASK_FIRST


async def test_a_run_says_that_something_waits_and_names_it_only_where_nobody_else_reads(
    world: World,
) -> None:
    task = ("routine", "r1")
    alone = await world.ready(world.run(task=task))
    assert alone.closing is not None and "their yes: mail, mine." in alone.closing
    room = await world.ready(world.run(ROOM, task=task))
    assert room.closing == f"{rule.IN_A_RUN} {rule.ONE_WAITS} {rule.THEY_ARE_ASKED}"
    assert _says(room, "mine") == _says(room, "nothing") == rule.IN_A_RUN, "a guess learns nothing"


async def _sign_in(world: World, at: datetime) -> None:
    async with world.sessions.begin() as s:
        await connector_tokens.upsert_connector_token(
            s, tenant_id=world.tenant.id, account_id=world.asker.id, agent_id=world.ids["mail"],
            server_url="https://mail.example.com/mcp", access_token_encrypted=b"t",
            refresh_token_encrypted=None, token_endpoint="https://auth.example.com/token",
            client_id="client", client_secret_encrypted=None, token_endpoint_auth_method="none",
            scope=None, resource=None, expires_at=None, refresh_owner="daimon", now=at,
        )  # fmt: skip


async def test_a_channel_yes_covers_that_channel_and_its_threads_alone(world: World) -> None:
    """Claim 3: also where outsiders read, there only with the switch, and never an account
    its person signed in to after it."""
    channel = world.turn(ROOM).channel
    assert channel is not None
    await world.allow("mine", "named", "mail", place=channel)
    everywhere = ["all", "mine", "named"]
    assert _keys(await world.ready(world.turn(ROOM))) == everywhere, "`mail` has no sign-in yet"
    thread = replace(ROOM, thread_id="t9")
    assert _keys(await world.ready(world.turn(thread, conversation="t9"))) == everywhere
    assert _keys(await world.ready(world.run(ROOM))) == everywhere, "their routine posts there"
    assert _keys(await world.ready(world.turn(replace(ROOM, room_id="200")))) == ["all"]
    assert not _open(await world.ready(world.turn(DM)))
    in_a_page = world.turn(ROOM, own=False, conversation="", common=True, page="open")
    from_a_tool = replace(world.run(ROOM), place=replace(world.run(ROOM).place, entry="handle"))
    assert not _open(await world.ready(in_a_page))
    assert not _open(await world.ready(from_a_tool))

    await _sign_in(world, datetime.now(UTC) - timedelta(days=1))
    assert "mail" in _keys(await world.ready(world.turn(ROOM))), "signed in before the yes"
    async with world.sessions.begin() as s:
        await connector_tokens.delete_connector_tokens_for_agent(s, agent_id=world.ids["mail"])
    await _sign_in(world, datetime.now(UTC) + timedelta(minutes=1))
    assert "mail" not in _keys(await world.ready(world.turn(ROOM))), "and after it"

    await world.outsiders_read()
    assert _keys(await world.ready(world.turn(ROOM))) == []
    await world.outside("mine")
    assert _keys(await world.ready(world.turn(ROOM))) == ["mine"]


async def test_a_yes_with_no_person_serves_only_who_asks_there_from_outside(world: World) -> None:
    """Claim 1's one exception: only in its channel, through its agent, with the switch on."""
    channel = world.turn(ROOM).channel
    assert channel is not None
    await world.outside("mine", "mail")
    await world.allow("mine", "mail", place=replace(channel, account_id=None))
    await world.outsiders_read()
    await world.outsiders_read("200")
    asker = AgentTurn(replace(world.turn(ROOM).place, person=None), AGENT, person=None, asked=True)
    assert _keys(await world.ready(asker)) == ["mine"], "never one that uses an own account"
    assert _keys(await world.ready(world.turn(ROOM))) == [], "a team member needs their own yes"
    for change in (
        {"asked": False},
        {"agent_id": "agent_other"},
        {"place": replace(asker.place, room_id="200")},
        {"place": replace(asker.place, entry="handle")},
        {"page": "outsiders", "common": True, "place": replace(asker.place, entry="handle")},
    ):
        assert _keys(await world.ready(replace(asker, **change))) == [], change
    await _guest(world)
    assert _keys(await world.ready(world.turn(ROOM, own=False))) == ["mine"], "a guest"
    await world.outside("mine", on=False)
    assert _keys(await world.ready(asker)) == []


async def test_a_thread_people_share_never_uses_anyone_s_own_account(world: World) -> None:
    """Claim 9: the next person goes on in the same session, so no day's yes counts either."""
    await world.allow()
    await world.set("agent_connections", "on")
    shared = world.turn(ROOM, own=False, conversation="", common=True)
    use = await world.ready(shared)
    assert (_keys(use), use.closed) == (["all"], rule.YOUR_OWN)
    channel = shared.channel
    assert channel is not None
    await _sign_in(world, datetime.now(UTC) - timedelta(days=1))
    await world.allow("mail", "mine", place=channel)
    assert _keys(await world.ready(shared)) == ["all", "mine"]


async def test_a_page_uses_only_what_everyone_who_opens_it_has(world: World) -> None:
    """Claim 9: also for its publisher, whose yes and account never count there."""
    await world.allow()
    await world.allow("mine", "mail")
    await world.set("agent_connections", "on")

    def asks(page: RoomKind) -> AgentTurn:
        return world.turn(own=False, conversation="", common=True, page=page)

    assert _keys(await world.ready(asks("open"))) == ["all"], "a page for the team"
    assert _keys(await world.ready(asks("outsiders"))) == [], "one people outside can open"
    await world.outside("all", "mine", "mail")
    assert _keys(await world.ready(asks("outsiders"))) == ["all"]
    await world.outside("all", on=False)
    async with world.sessions.begin() as s:
        await make_web_person(s, tenant=world.tenant, account=world.asker)
        await s.execute(update(WebPerson).values(kind="visitor"))
    use = await world.ready(asks("open"))
    assert (_keys(use), use.closed) == ([], rule.OUTSIDERS), "a visitor asks"


async def test_blocked_or_off_or_unreadable_uses_nothing(world: World) -> None:
    """Also what everyone has. A yes does not outlive the block."""
    await world.allow()
    await world.set("agent_connections", "off")
    assert await world.use() == Refused(rule.OFF)
    await world.set("agent_connections", "ask")
    assert (await world.ready()).closed == rule.ASK_FIRST, "people are asked again"
    await world.set("connections", "off")
    assert await world.use() == Refused(rule.OFF)
    unread = await rule.agent_use(
        _unreadable(), make_settings(), world.turn(), now=datetime.now(UTC)
    )
    assert unread == Refused(rule.UNCHECKED)


async def _own(world: World, how: str, role: Role, *, web_admin: bool = False) -> uuid.UUID:
    """Someone who owns the agent in the way `how` names, holding `role` in the chat workspace."""
    async with world.sessions.begin() as s:
        who = await make_account(s, tenant=world.tenant)
        await make_platform_principal(
            s, platform="discord", external_id="u2", tenant=world.tenant, account=who
        )
        await set_role(s, who.id, role)
        if web_admin:
            await web_roles.set_workspace_role(
                s, tenant_id=world.tenant.id, account_id=who.id, role="admin",
                granted_by_account_id=None,
            )  # fmt: skip
        ids = {"tenant_id": world.tenant.id, "agent_id": world.agent_id, "account_id": who.id}
        if how == "owner":
            await agent_owners.record_creator(s, **ids)
        else:
            await agent_owners.add_co_owner(s, **ids, added_by_account_id=None)
    return who.id


@pytest.mark.parametrize("how", ["owner", "co-owner"])
@pytest.mark.parametrize(
    ("role", "web_admin", "counts"),
    [(Role.ADMIN, False, True), (Role.USER, True, True), (Role.USER, False, False)],
)
async def test_on_counts_only_while_every_owner_is_an_admin(
    world: World, how: str, role: Role, web_admin: bool, counts: bool
) -> None:
    """Claim 9: otherwise the agent asks first."""
    await world.set("agent_connections", "on")
    assert _open(await world.ready()), "an agent with no owner is only admins' to change"
    await _own(world, how, role, web_admin=web_admin)
    use = await world.ready()
    assert (_open(use), use.closed) == ((True, None) if counts else (False, rule.ASK_FIRST))


async def test_on_acts_as_ask_first_in_a_turn_another_agent_s_text_began(world: World) -> None:
    """Claim 9: a handed-over task is not the person's message; a yes they gave still counts."""
    await world.set("agent_connections", "on")
    handed = world.turn(own=False)
    assert (await world.ready(handed)).closed == rule.YOUR_OWN, "nobody can be asked in it"
    await world.allow()
    assert _open(await world.ready(handed))


@pytest.mark.parametrize("how", ["owner", "co-owner"])
async def test_on_set_for_a_members_agent_never_counts_for_their_going(
    world: World, how: str
) -> None:
    """Claim 9: with the owner erased, or gone from the workspace, it still asks first."""
    await world.set("agent_connections", "on")
    who = await _own(world, how, Role.USER)
    async with world.sessions.begin() as s:
        await forget_left(s, tenant_id=world.tenant.id, platform="discord", user_ids=["u2"])
    assert not _open(await world.ready()), "who left is its owner still, and no admin"
    await purge_account(sm=world.sessions, account_id=who, doors=(), confirmation=None)
    use = await world.ready()
    assert (_open(use), use.closed) == (False, rule.ASK_FIRST)


async def test_an_owner_whose_account_is_gone_leaves_an_agent_that_asks_until_an_admin_names_one(
    world: World,
) -> None:
    """Claim 9: no owner yet is not "no owner at all". The row stays with no account, On does
    not count, every reader sees no owner, and an admin gives it a new one or none."""
    gone = await _own(world, "owner", Role.ADMIN)
    await world.set("agent_connections", "on")
    assert _open(await world.ready()), "its owner is an admin"
    await purge_account(sm=world.sessions, account_id=gone, doors=(), confirmation=None)
    await world.set("agent_connections", "on")
    use = await world.ready()
    assert (_open(use), use.closed) == (False, rule.ASK_FIRST), "an admin has to name an owner"

    async with world.sessions() as s:
        ids = (world.tenant.id, world.agent_id)
        assert await agent_owners.ownerless(s, *ids)
        assert await agent_owners.owner_of(s, *ids) is None
        assert await agent_owners.owners_of_many(s, ids[0], [ids[1]]) == {}
        assert await agent_owners.owner_identities(s, ids[0], [ids[1]], platform="discord") == {}
        assert await agent_owners.with_owners(s, ids[0], [ids[1]]) == {ids[1]}, "it has a row"
        assert not await agent_owners.is_owner(s, *ids, world.asker.id)

    async with world.sessions.begin() as s:
        await set_role(s, world.asker.id, Role.ADMIN)
        await agent_ownership.replace_agent_owners(
            s, tenant_id=world.tenant.id, agent_id=world.agent_id, owner_account_id=world.asker.id,
            co_owner_account_ids=[], by_account_id=world.asker.id,
        )  # fmt: skip
    assert _open(await world.ready()), "named an admin"
    async with world.sessions() as s:
        assert not await agent_owners.ownerless(s, world.tenant.id, world.agent_id)
        assert await agent_owners.is_owner(s, world.tenant.id, world.agent_id, world.asker.id)


async def test_an_admin_who_names_no_owner_returns_the_agent_to_the_admins(world: World) -> None:
    gone = await _own(world, "owner", Role.USER)
    await purge_account(sm=world.sessions, account_id=gone, doors=(), confirmation=None)
    await world.set("agent_connections", "on")
    assert not _open(await world.ready())
    async with world.sessions.begin() as s:
        changed = await agent_ownership.replace_agent_owners(
            s, tenant_id=world.tenant.id, agent_id=world.agent_id, owner_account_id=None,
            co_owner_account_ids=[], by_account_id=None,
        )  # fmt: skip
    assert changed
    async with world.sessions() as s:
        assert not await agent_owners.ownerless(s, world.tenant.id, world.agent_id)
    assert _open(await world.ready()), "no row at all is the admins' own"


async def test_on_ends_when_a_co_owner_stops_being_an_admin_or_cannot_be_read(world: World) -> None:
    """Claim 9, at the next use, whatever the owner is."""
    await world.set("agent_connections", "on")
    async with world.sessions.begin() as s:
        await agent_owners.record_creator(
            s, tenant_id=world.tenant.id, agent_id=world.agent_id, account_id=world.asker.id
        )
        await set_role(s, world.asker.id, Role.ADMIN)
    co_owner = await _own(world, "co-owner", Role.ADMIN)
    assert _open(await world.ready())
    async with world.sessions.begin() as s:
        await set_role(s, co_owner, Role.USER)
    assert not _open(await world.ready()), "demoted"

    async with world.sessions.begin() as s:
        await set_role(s, co_owner, Role.ADMIN)
    ids = {"tenant_id": world.tenant.id, "agent_id": AGENT}
    assert await rule.member_owners(world.sessions, **ids) == frozenset()
    assert await rule.member_owners(_unreadable(), **ids) is None, "nobody can say, so it asks"


async def test_an_owner_with_two_logins_on_the_platform_still_ends_on(world: World) -> None:
    """Their going ends On for their agents, however many logins they had."""
    who = await _own(world, "owner", Role.ADMIN)
    async with world.sessions.begin() as s:
        account = await get_account(s, who)
        assert account is not None
        await make_platform_principal(
            s, platform="discord", external_id="u3", tenant=world.tenant, account=account
        )
    await world.set("agent_connections", "on")
    assert _open(await world.ready())
    async with world.sessions.begin() as s:
        await rule.end_on_for_owner(s, account_id=who)
    assert not _open(await world.ready()), "On was cleared, so the agent asks first"


SETTING = "dm:setting"


async def _timer_turn(world: World, *, own_turn: bool, running_in: str = "dm:fresh") -> AgentTurn:
    """The turn of a timer that was set in the thread `SETTING` and runs in a new scope."""
    now = datetime.now(UTC)
    async with world.sessions.begin() as s:
        made = await create_origin(
            s, tenant_id=world.tenant.id, account_id=world.asker.id, platform=world.platform,
            parent_channel_id=running_in, thread_id=running_in, responder_ma_agent_id=AGENT,
            responder_name="Analyst", configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER, expires_at=now + timedelta(days=1),
            now=now, sender_foreign=False, shared_channel=False, attended=False,
        )  # fmt: skip
        row = await make_task_continuation(
            s, tenant_id=world.tenant.id, platform=world.platform, parent_channel_id=SETTING,
            thread_id=SETTING, requester_account_id=world.asker.id,
            requester_external_user_id="u1", target_ma_agent_id=AGENT, target_name="Analyst",
            reason="timer", idempotency_key=uuid.uuid4(),
        )  # fmt: skip
        await s.execute(
            update(TaskContinuation)
            .where(TaskContinuation.id == row.id)
            .values(
                status="claimed",
                lease_owner=made.id.hex,
                started_at=now,
                lease_expires_at=now + timedelta(minutes=5),
                own_turn=own_turn,
            )
        )
        place = of_turn(made, person=world.asker.id, asker_user_id=None, held=None)
        return await rule.turn_of(s, made, place, now=now)


async def test_a_timer_keeps_the_yes_of_the_turn_that_set_it(world: World) -> None:
    """Claim 3: a timer runs in a new scope, and still has the yes of the conversation that set
    it, but only if its person set it in a turn of their own."""
    await world.set("agent_connections", "on")
    setting = world.turn(conversation=SETTING).consent(Room("private"))
    assert setting is not None
    await world.allow("mine", place=setting)
    kept = await _timer_turn(world, own_turn=True)
    assert _open(await world.ready(kept)), "the yes of the turn that set it"
    handed_over = await _timer_turn(world, own_turn=False)
    assert not _open(await world.ready(handed_over)), "a task another agent handed over"


async def _report_turn(
    world: World, *, owner: Any = None, agent: str = AGENT, reason: str = "watch_report"
) -> tuple[AgentTurn, uuid.UUID]:
    """The turn that reports what a watch found, run by nobody's message, and the watch's id."""
    now = datetime.now(UTC)
    async with world.sessions.begin() as s:
        watch = Watch(
            tenant_id=world.tenant.id, owner_account_id=(owner or world.asker).id,
            owner_external_id="u1", platform=world.platform, parent_channel_id="c1",
            thread_id="t1", agent_id=agent, agent_name="Analyst", session_id="sesn_t1",
            instructions="watch", producer=f"p-{uuid.uuid4()}", page_id=uuid.uuid4(),
            status="active", expires_at=now + timedelta(days=7),
        )  # fmt: skip
        s.add(watch)
        await s.flush()
        made = await create_origin(
            s, tenant_id=world.tenant.id, account_id=world.asker.id, platform=world.platform,
            parent_channel_id="dm:report", thread_id="dm:report", responder_ma_agent_id=AGENT,
            responder_name="Analyst", configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER, expires_at=now + timedelta(days=1),
            now=now, sender_foreign=False, shared_channel=False, attended=False,
        )  # fmt: skip
        key = uuid.uuid4()
        row = await make_task_continuation(
            s, tenant_id=world.tenant.id, platform=world.platform, parent_channel_id="c1",
            thread_id="t1", requester_account_id=world.asker.id, requester_external_user_id="u1",
            target_ma_agent_id=AGENT, target_name="Analyst", reason=reason, idempotency_key=key,
        )  # fmt: skip
        await s.execute(
            update(TaskContinuation)
            .where(TaskContinuation.id == row.id)
            .values(
                status="claimed", lease_owner=made.id.hex, started_at=now,
                lease_expires_at=now + timedelta(minutes=5),
            )
        )  # fmt: skip
        s.add(WatchFiring(wake_key=key, watch_id=watch.id, revision=1, generation=1))
        await s.flush()
        place = of_turn(made, person=world.asker.id, asker_user_id=None, held=None)
        return await rule.turn_of(s, made, place, now=now), watch.id


async def test_a_watch_report_has_its_owner_s_yes_for_the_watch_and_nothing_more(
    world: World,
) -> None:
    """Claim 3: the turn that reports a watch's finding runs for the watch's owner, and only a
    yes they gave this watch counts: not another connection, another watch or another person's."""
    await world.set("agent_connections", "on")
    turn, watch_id = await _report_turn(world)
    assert turn.task == ("watch", str(watch_id))
    assert turn.person is not None and turn.person.account_id == world.asker.id
    assert not (turn.conversation or turn.own or turn.asked)
    assert _keys(await world.ready(turn)) == ["all", "named"], "what is shared, before a yes"

    key = turn.standing[0]
    assert key is not None
    await world.allow("mine", place=key)
    assert _keys(await world.ready(turn)) == ["all", "mine", "named"], "the one it was given"

    other_turn, _ = await _report_turn(world)
    assert other_turn.task != turn.task
    assert not _open(await world.ready(other_turn)), "another watch has its own"


async def test_only_the_watch_of_the_turn_s_person_and_agent_gives_a_task(world: World) -> None:
    async with world.sessions.begin() as s:
        other = await make_account(s, tenant=world.tenant)
    for kwargs in (
        {"owner": other},
        {"agent": "agent_other"},
        {"reason": "timer"},
    ):
        turn, _ = await _report_turn(world, **kwargs)
        assert turn.task is None, kwargs
