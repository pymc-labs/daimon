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
from daimon.core.connections.approval import SIGN_IN_FIRST, approve, stop
from daimon.core.connections.model import Done, Person, Reach, Refused, needs_yes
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
from daimon.core.stores import (
    agent_owners,
    connection_approvals,
    connection_consents,
    connector_tokens,
)
from daimon.core.stores import connections as store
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
    return Reach(conn, shares=shares)


EVERYONE, THIS_SPACE = share("everyone"), share("space", HERE)
ROOMS: tuple[RoomKind, ...] = ("private", "space", "open", "outsiders", "unreadable")
SOME = ("run", "named", "named", "switch", "never")
EVERYBODY = ("run", "run", "run", "switch", "switch")
OF_THE_SPACE = ("run", "run", "named", "never", "never")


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
    `some` in a room that is not that Space's: it works there once it is named, and in a room
    outsiders read only while its switch is on."""
    rooms = [Room(kind, HERE if kind != "private" else None) for kind in ROOMS]
    assert tuple(rule.ROOM_RULE[rule.who_has(reach, room)][room.kind] for room in rooms) == answers


def test_who_is_asked_before_a_connection_is_used() -> None:
    """The one rule: never who added it, who said yes or signed in, nor anyone while an admin
    lets it in for everyone."""
    me, conn = uuid.uuid4(), connection(added_by=uuid.uuid4())
    assert needs_yes(conn, me, ())
    assert needs_yes(conn, me, [uuid.uuid4()]), "a yes to another one"
    assert not needs_yes(conn, me, [conn.id])
    assert not needs_yes(connection(added_by=me), me, ())
    assert not needs_yes(connection(preapproved=True), me, ())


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
    """Claim 1: not the agent's owner, the session's owner or an earlier asker; and only who is
    there in their own conversation is asked."""
    assert ROOM.person is not None
    person = Person(ROOM.tenant_id, ROOM.person, "discord", "u1")
    for change in ({"person": uuid.uuid4()}, {"person": None}, {"tenant_id": uuid.uuid4()}):
        with pytest.raises(ValueError, match="only for the person"):
            AgentTurn(replace(ROOM, **change), AGENT, person)
    with pytest.raises(ValueError, match="answers a card"):
        AgentTurn(replace(ROOM, attended=False), AGENT, person, asks=True)
    with pytest.raises(ValueError, match="answers a card"):
        AgentTurn(ROOM, AGENT, person, asks=True, common=True)
    with pytest.raises(ValueError, match="own turn"):
        AgentTurn(ROOM, AGENT, person, own=True)


@pytest.mark.parametrize(
    ("agent", "kind", "step", "where", "runs"),
    [
        ("agent_01Helper", "channel", "live", "step", {"look", "move"}),
        ("agent_01Helper", "thread", "test", "run", {"look"}),
        ("agent_01Helper", "dm", "live", "step", {"look", "move"}),
        ("agent_01Helper", "dm", "test", "run", {"look"}),
        ("agent_01Helper", "dm", None, "run", {"look"}),
        ("dm_agent_helper", "channel", "live", "step", {"look", "move"}),
        ("dm_agent_helper", "channel", "test", "run", {"look"}),
        ("dm_agent_helper", "channel", None, "run", {"look"}),
        ("dm_agent_helper", "dm", "live", "step", {"look", "move"}),
        ("dm_agent_helper", "dm", None, "nowhere", set[str]()),
        ("sh_agent_helper", "channel", "live", "nowhere", set[str]()),
        ("sh_agent_helper", "dm", "live", "nowhere", set[str]()),
        ("sh_agent_helper", "channel", "test", "nowhere", set[str]()),
        ("sh_agent_helper", "channel", None, "nowhere", set[str]()),
    ],
)
def test_what_a_run_nobody_attends_may_use_of_a_data_server(
    agent: str, kind: Any, step: Any, where: str, runs: set[str]
) -> None:
    """Only a live workflow step, in a Discord room or nowhere, may be let to change
    anything. `dm` is where a step that works nowhere is."""
    kinds = {"look": "read", "move": "write", "pay": "needs_a_person"}
    door = DoorSettings.model_validate({"tools": list(kinds.items())})
    routine = None if step else uuid.uuid4()
    place = replace(ROOM, entry="routine", kind=kind, attended=False, routine_id=routine)
    turn = AgentTurn(place, agent, None, step=step)
    assert turn.where == where
    assert {tool for tool in kinds if tool_fit(door, tool, turn.where) == "runs"} == runs


@pytest.mark.parametrize("agent", ["agent_01Helper", "dm_agent_helper"])
def test_hosted_dm_fire_place_uses_the_proof_for_either_agent_id(agent: str) -> None:
    place = replace(ROOM, entry="routine", kind="dm", attended=False, routine_id=uuid.uuid4())
    assert AgentTurn(place, agent, dm_fire=True).where == "run"
    assert AgentTurn(place, agent, dm_fire=False).where == "nowhere"
    assert AgentTurn(place, agent).where == ("run" if agent.startswith("agent_") else "nowhere")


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
    """An asker who added `mine`; somebody else shared `all` with everyone and `named` with the
    asker alone; `mail` is everyone's too, but each person signs in to it."""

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
        fields: dict[str, Any] = {"asks": own, "own": own, "asked": True} | more
        return AgentTurn(place, AGENT, self.person, **fields)

    def in_an_app(self, **more: Any) -> AgentTurn:
        """The asker's message through their own app, where no card reaches them."""
        place = replace(DM, entry="handle", kind="personal", room_id=None)
        return self.turn(place, own=False, asked=False, **more)

    def run(self, place: CallPlace = DM, **more: Any) -> AgentTurn:
        """A run for the asker that nobody attends."""
        place = replace(place, entry="routine", attended=False)
        return self.turn(place, own=False, asked=False, **more)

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

    async def allow(self, *keys: str) -> None:
        """The asker's yes to each connection of `keys`, or to each they have. Where they sign in
        themselves (`mail`, `calendar`), the sign-in is the yes."""
        for key in keys or self.ids:
            if key in ("mail", "calendar"):
                await _sign_in(self, datetime.now(UTC), key)
                continue
            done = await approve(
                self.sessions, self.person, self.ids[key], now=datetime.now(UTC)
            )  # fmt: skip
            assert isinstance(done, Done), done

    async def keep_open(self, *keys: str, person: bool = True) -> None:
        """The move keeps these usable in the channel of `ROOM`, for the asker or for whoever
        reads it from outside."""
        channel = self.turn(ROOM).channel
        assert channel is not None
        async with self.sessions.begin() as session:
            for key in keys:
                await connection_consents.allow(
                    session, channel if person else replace(channel, account_id=None),
                    self.ids[key],
                )  # fmt: skip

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
                s, tenant_id=tenant.id, connection_id=made[key].id,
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


def _waiting(use: AgentUse) -> list[str]:
    return sorted(reach.connection.key for reach in use.waiting)


def _unreadable() -> Sessions:
    """A database that cannot be read."""

    def broken() -> AsyncSession:
        raise RuntimeError("database")

    return cast("Sessions", broken)


async def _guest(world: World) -> None:
    """The asker turns out to be of another organisation."""
    async with world.sessions.begin() as s:
        await mark_principal_foreign(s, account_id=world.asker.id)


async def test_one_yes_counts_in_every_chat_room_agent_and_run(world: World) -> None:
    """The first use asks, once; after that nobody and nothing asks again."""
    use = await world.ready()
    assert (_keys(use), _waiting(use)) == (["mine"], ["all", "mail", "named"])
    assert _says(use, "all") == f"These wait for their yes: all. {rule.ASK_THEM}"
    assert _says(use, "nothing") == rule.UNKNOWN

    await world.allow("all")
    web = replace(DM, platform="web", tenant_id=world.tenant.id, person=world.asker.id)
    for name, turn in {
        "the chat it was given in": world.turn(),
        "a channel": world.turn(ROOM),
        "the web": AgentTurn(web, AGENT, replace(world.person, platform="web"), asks=True),
        "their own app": world.in_an_app(),
        "another agent": replace(world.turn(), agent_id="agent_other"),
        "a task another agent handed over": world.turn(own=False),
        "a timer": world.turn(own=False, asked=False),
        "a routine": world.run(task=("routine", "r1")),
        "a watch": world.run(task=("watch", "w1")),
        "a workflow": world.run(task=("workflow", "f1")),
        "a thread people share": world.turn(ROOM, own=False, common=True),
    }.items():
        use = await world.ready(turn)
        assert "all" in _keys(use) and "all" not in _waiting(use), name
        assert "mail" not in _keys(use), f"a yes for one connection is none for another: {name}"


async def test_a_stop_asks_again(world: World) -> None:
    now = datetime.now(UTC)
    await world.allow()
    assert isinstance(await stop(world.sessions, world.person, world.ids["all"], now=now), Done)
    for turn in (world.turn(), world.run(task=("routine", "r1"))):
        use = await world.ready(turn)
        assert (_waiting(use), _keys(use)) == (["all"], ["mail", "mine", "named"])
    own = await stop(world.sessions, world.person, world.ids["mine"], now=now)
    assert isinstance(own, Refused), "what they added asks nobody, so there is nothing to stop"


async def test_who_signed_in_and_anyone_an_admin_lets_in_are_never_asked(world: World) -> None:
    await _sign_in(world, datetime.now(UTC))
    async with world.sessions.begin() as session:
        await store.set_preapproved(
            session, tenant_id=world.tenant.id, connection_id=world.ids["all"], preapproved=True
        )
    use = await world.ready()
    assert (_keys(use), _waiting(use)) == (["all", "mail", "mine"], ["named"])


async def test_where_each_signs_in_a_yes_waits_for_the_sign_in(world: World) -> None:
    mail, now = world.ids["mail"], datetime.now(UTC)
    refused = await approve(world.sessions, world.person, mail, now=now)
    assert refused == Refused(SIGN_IN_FIRST.format(name="mail"))
    assert "mail" in _waiting(await world.ready()), "and nothing was recorded"
    await _sign_in(world, now)
    assert isinstance(await approve(world.sessions, world.person, mail, now=now), Done)


async def test_a_stop_that_is_refused_keeps_the_yes(world: World) -> None:
    await world.allow("all")
    async with world.sessions.begin() as session:
        await connection_approvals.approve(
            session, tenant_id=world.tenant.id, account_id=world.asker.id,
            connection_id=world.ids["mail"],
        )  # fmt: skip
        await store.set_preapproved(
            session, tenant_id=world.tenant.id, connection_id=world.ids["all"], preapproved=True
        )
    await _sign_in(world, datetime.now(UTC))
    now = datetime.now(UTC)
    for key in ("all", "mail"):
        assert isinstance(
            await stop(world.sessions, world.person, world.ids[key], now=now), Refused
        )
    async with world.sessions.begin() as session:
        await store.set_preapproved(
            session, tenant_id=world.tenant.id, connection_id=world.ids["all"], preapproved=False
        )
        await connector_tokens.delete_connector_tokens_for_agent(
            session, agent_id=world.ids["mail"]
        )
    assert _keys(await world.ready()) == ["all", "mail", "mine"], "nothing was taken back"


async def test_a_yes_is_one_person_s(world: World) -> None:
    await world.allow()
    async with world.sessions.begin() as s:
        other = await make_account(s, tenant=world.tenant)
        await make_platform_principal(
            s, platform="discord", external_id="u9", tenant=world.tenant, account=other
        )
    person = replace(world.person, account_id=other.id, platform_user_id="u9")
    here = world.turn(ROOM)
    theirs = replace(here, place=replace(here.place, person=other.id), person=person)
    use = await world.ready(theirs)
    assert (_keys(use), _waiting(use)) == ([], ["all", "mail"]), "in the same thread"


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


async def test_a_room_uses_what_only_the_person_has_once_it_is_named(any_world: World) -> None:
    """Claim 7: a team room's list holds what only the person has, marked, and names what of it
    waits; a log line says nothing of them, and an exact name that waits reads as one that does
    not exist. A shared channel (a Slack Connect channel on Slack) is read by outsiders."""
    world = any_world
    use = await world.ready(world.turn(ROOM))
    assert (_keys(use), _waiting(use), use.closed) == ([], ["all", "mail"], None)
    assert [r.connection.key for r in use.theirs] == ["mine"], "listed, marked"
    assert [r.connection.key for r in use.theirs_waiting] == ["named"], "named as waiting"
    assert use.closing == (
        f"These wait for their yes: all, mail. {rule.ASK_THEM} "
        f"{rule.WAITING_THEIRS.format(names='named')} {rule.SOME_HAVE}"
    )
    assert "mine" not in repr(use) and "named" not in repr(use)
    assert isinstance(use.find("mine"), Reach), "they named it, and added it"
    assert _says(use, "named") == _says(use, "nothing"), "a guess learns nothing"
    await world.allow()
    use = await world.ready(world.turn(ROOM))
    assert _keys(use) == ["all", "mail"] and isinstance(use.find("named"), Reach)
    await world.outsiders_read()
    use = await world.ready(world.turn(ROOM))
    assert (_keys(use), use.closed) == ([], rule.OUTSIDERS), "people from outside read it"
    await world.outside("all", "mine")
    use = await world.ready(world.turn(ROOM))
    assert _keys(use) == ["all", "mine"], "the switch opens what the person has, nothing else"
    assert _says(use, "named") == _says(use, "nothing") == rule.OUTSIDERS
    use = await world.ready(world.turn(DM))
    assert "named" in _keys(use), "a direct message is private"


@pytest.mark.parametrize(
    ("said", "found"),
    [
        ("Pack", True), ("packs connection", True), ("google calendar", True),
        ("trakcer", True), ("the CALENDAR tool", True), ("cal", True),
        ("zebra", False), ("a connection", False), ("", False),
    ],
)  # fmt: skip
def test_a_look_finds_what_the_person_said_part_of_or_with_a_word_of_it(
    said: str, found: bool
) -> None:
    """Claim 7: a part of a name, a whole word of it among others, or a small slip; a word of
    fewer than four letters is never matched by itself."""
    words = ("packs", "Calendar", "tracker.example.com")
    assert rule.resembles(said, words) is found


async def test_a_handle_is_its_own_before_any_name_shared_or_not(world: World) -> None:
    """Claim 7: what the list shows by handle is what a call, a card and a yes mean: a name that
    is another connection's too never takes it over."""
    async with world.sessions.begin() as session:
        twin = await store.create_connection(
            session, tenant_id=world.tenant.id, key="twin", name="mine", sign_in="none",
            url="https://twin.example.com/mcp", signed_server=None, added_by=None,
        )  # fmt: skip
        await store.add_share(
            session, tenant_id=world.tenant.id, connection_id=twin.id, requested_by=None,
            audience="everyone", person_id=None,
        )  # fmt: skip
    world.ids["twin"] = twin.id
    await world.allow()
    use = await world.ready(world.turn(ROOM))
    assert "mine" in [r.connection.key for r in use.theirs] and "twin" in _keys(use)
    for found in (use.find("mine"), rule.named_for_yes(use, "mine"), use.named("mine")):
        assert isinstance(found, Reach) and found.connection.key == "mine"
    twice = use.find("twin")
    assert isinstance(twice, Reach) and twice.connection.key == "twin"


async def test_a_room_a_spaces_guests_read_or_a_run_nobody_asks_in_tells_of_less(
    world: World,
) -> None:
    """Claim 7: what only the asker has is not listed where a Space's guests read, and what of it
    waits is not named where its yes is asked in private: a list never leads to a message to
    its owner. An exact name still asks them there."""
    use = await world.ready(world.turn(ROOM))
    guests = replace(use, room=Room("open", reading_space_id=uuid.uuid4()))
    assert guests.theirs == guests.theirs_waiting == ()
    assert rule.SOME_HAVE not in (guests.closing or "")
    run = await world.ready(world.run(ROOM, task=("routine", "r1")))
    assert run.how == rule.THEY_ARE_ASKED and run.theirs_waiting == ()
    assert [r.connection.key for r in run.theirs] == ["mine"], "its owner's ready ones stay"
    assert rule.WAITING_THEIRS.split("{")[0] not in (run.closing or "")
    assert isinstance(run.named("named"), Reach), "an exact name still asks them"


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
    await world.allow("all")
    use = await world.ready(world.turn(ROOM))
    closed = {None: rule.TRY_AGAIN, "shared": rule.OUTSIDERS}.get(kind)
    assert use.closed == (closed if platform == "teams" else None)
    assert _keys(use) == (["all"] if use.closed is None else [])


async def test_a_teams_group_chat_may_have_people_from_outside(
    committing_sessionmaker: Sessions,
) -> None:
    world = await _world(committing_sessionmaker, "teams")
    await world.allow("all")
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
        for wanted in ("named", " NAMED ", "https://named.example.com/mcp/"):
            found = rule.named_for_yes(use, wanted)
            assert isinstance(found, Reach) and found.connection.key == "named", wanted
    assert rule.named_for_yes(room, "nothing") == Refused(rule.PRIVATE_ONLY)
    assert rule.named_for_yes(private, "nothing") == Refused(rule.UNKNOWN)

    mail = await rule.for_yes(world.sessions, world.turn(), private, "mail")
    assert mail == Refused(rule.SIGN_IN_FIRST), "the sign-in card asks for both"

    await world.outsiders_read()
    use = await world.ready(world.turn(ROOM))
    assert {rule.named_for_yes(use, name) for name in ("named", "nothing")} == {
        Refused(rule.OUTSIDERS)
    }
    for says, turn in {
        rule.YOUR_OWN: world.turn(own=False),
        rule.THEY_ARE_ASKED: world.run(task=("routine", "r1")),
    }.items():
        use = await world.ready(turn)
        for name in ("named", "nothing"):
            assert await rule.for_yes(world.sessions, turn, use, name) == Refused(says)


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
    assert _keys(app) == ["mine"]
    assert _says(app, "all") == f"These wait for their yes: all. {says}"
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
    await world.set("audience_hold", "on")
    use = await world.ready(world.turn(ROOM))
    assert (_keys(use), use.closed) == ([], rule.TRY_AGAIN)
    assert _says(use, "all") == rule.TRY_AGAIN
    await world.outside("all", "mine")
    assert _keys(await world.ready(world.turn(ROOM))) == ["all"]


async def test_a_run_waits_for_its_owner_s_yes_and_says_how_they_are_asked(world: World) -> None:
    """A name is told only where nobody else reads."""
    task = ("routine", "r1")
    alone = await world.ready(world.run(task=task))
    assert _keys(alone) == ["mine"]
    assert alone.closing == f"These wait for their yes: all, mail, named. {rule.THEY_ARE_ASKED}"
    room = await world.ready(world.run(ROOM, task=task))
    assert room.closing is not None and "all, mail." in room.closing
    assert _says(room, "named") == _says(room, "nothing"), "a guess learns nothing"


async def test_with_nobody_known_nothing_runs(world: World) -> None:
    await world.allow()
    nobody = AgentTurn(replace(world.run().place, person=None), AGENT)
    use = await world.ready(nobody)
    assert (_keys(use), use.closed) == ([], rule.NOBODY), "not even what everyone has"


async def test_a_private_chat_ends_with_what_waits_or_the_offer_of_one(world: World) -> None:
    """A few by name, then how many more; and an agent whose person has none offers one."""
    use = await world.ready()
    waiting = tuple(_reach(key=f"c{n}") for n in range(8))
    many = replace(use, waiting=waiting)
    assert many.closing == (
        f"These wait for their yes: c0, c1, c2, c3, c4 and 3 more. {rule.ASK_THEM}"
    )
    first, last = waiting[0], waiting[-1]
    off = replace(first, connection=first.connection.model_copy(update={"paused": True}))
    assert replace(use, waiting=(off, last)).closing == (
        f"These wait for their yes: c7. {rule.ASK_THEM}"
    ), "a yes opens no paused one"
    assert replace(use, usable=(), waiting=(off,)).closing is None, "they have one, only paused"
    await world.allow()
    assert (await world.ready()).closing is None, "nothing waits"

    async with world.sessions.begin() as s:
        for connection_id in world.ids.values():
            await store.delete_connection(s, tenant_id=world.tenant.id, connection_id=connection_id)
    assert (await world.ready()).closing == rule.OFFER_ONE
    assert (await world.ready(world.turn(ROOM))).closing == rule.BY_NAME


async def _sign_in(world: World, at: datetime, key: str = "mail") -> None:
    async with world.sessions.begin() as s:
        await connector_tokens.upsert_connector_token(
            s, tenant_id=world.tenant.id, account_id=world.asker.id, agent_id=world.ids[key],
            server_url=f"https://{key}.example.com/mcp", access_token_encrypted=b"t",
            refresh_token_encrypted=None, token_endpoint="https://auth.example.com/token",
            client_id="client", client_secret_encrypted=None, token_endpoint_auth_method="none",
            scope=None, resource=None, expires_at=None, refresh_owner="daimon", now=at,
        )  # fmt: skip


async def test_a_channel_the_move_kept_open_lists_there_what_only_the_person_has(
    world: World,
) -> None:
    """In that channel and its threads alone; where outsiders read, only with the switch; and
    never an account its person signed in to after it."""
    await world.allow()
    await world.keep_open("mine", "named")
    everywhere = ["all", "mail", "mine", "named"]
    assert _keys(await world.ready(world.turn(ROOM))) == everywhere
    assert _keys(await world.ready(world.turn(replace(ROOM, thread_id="t9")))) == everywhere
    assert _keys(await world.ready(world.run(ROOM))) == everywhere, "their routine posts there"
    in_a_page = world.turn(ROOM, own=False, common=True, page="open")
    from_a_tool = replace(world.run(ROOM), place=replace(world.run(ROOM).place, entry="handle"))
    for elsewhere in (world.turn(replace(ROOM, room_id="200")), in_a_page, from_a_tool):
        assert "mine" not in _keys(await world.ready(elsewhere))

    await world.outsiders_read()
    assert _keys(await world.ready(world.turn(ROOM))) == []
    await world.outside("mine")
    assert _keys(await world.ready(world.turn(ROOM))) == ["mine"]


async def test_an_account_signed_in_to_after_the_move_is_not_kept_open(world: World) -> None:
    async with world.sessions.begin() as s:
        for row in await store.list_shares(s, tenant_id=world.tenant.id):
            if row.connection_id == world.ids["mail"]:
                await store.drop_share(s, tenant_id=world.tenant.id, share_id=row.id)
        await store.add_share(
            s, tenant_id=world.tenant.id, connection_id=world.ids["mail"], audience="person",
            person_id=world.asker.id, requested_by=None,
        )  # fmt: skip
    await _sign_in(world, datetime.now(UTC) - timedelta(days=1))
    await world.keep_open("mail")
    assert "mail" in _keys(await world.ready(world.turn(ROOM))), "signed in before the move"
    async with world.sessions.begin() as s:
        await connector_tokens.delete_connector_tokens_for_agent(s, agent_id=world.ids["mail"])
    await _sign_in(world, datetime.now(UTC) + timedelta(minutes=1))
    assert "mail" not in _keys(await world.ready(world.turn(ROOM))), "and after it"


async def test_a_yes_with_no_person_serves_only_who_asks_there_from_outside(world: World) -> None:
    """Claim 1's one exception: only in its channel, through its agent, with the switch on."""
    await world.outside("mine", "mail")
    await world.keep_open("mine", "mail", person=False)
    await world.outsiders_read()
    await world.outsiders_read("200")
    asker = AgentTurn(replace(world.turn(ROOM).place, person=None), AGENT, person=None, asked=True)
    assert _keys(await world.ready(asker)) == ["mine"], "never one that uses an own account"
    assert _keys(await world.ready(world.turn(ROOM))) == ["mine"], "who has it, with the switch on"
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
    """Claim 9: the next person goes on in the same session, so what only one of them has, or has
    not said yes to, stays out, also by name."""
    shared = world.turn(ROOM, own=False, common=True)
    use = await world.ready(shared)
    assert (_keys(use), _waiting(use), use.closed) == ([], [], rule.YOUR_OWN)
    await world.allow()
    use = await world.ready(shared)
    assert _keys(use) == ["all"]
    assert use.theirs == use.theirs_waiting == (), "nothing only one has is listed there"
    assert _says(use, "mine") == _says(use, "nothing") == rule.YOUR_OWN
    await _sign_in(world, datetime.now(UTC) - timedelta(days=1))
    await world.keep_open("mail", "mine")
    assert _keys(await world.ready(shared)) == ["all", "mine"]


async def test_a_page_uses_only_what_everyone_who_opens_it_has(world: World) -> None:
    """Claim 9: also for its publisher, whose yes and account never count there."""
    await world.allow()

    def asks(page: RoomKind) -> AgentTurn:
        return world.turn(own=False, common=True, page=page)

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
    """Also what everyone has. On is the default, and a yes outlives the switch."""
    await world.allow()
    await world.set("agent_connections", "off")
    assert await world.use() == Refused(rule.OFF)
    await world.set("agent_connections", "on")
    assert _waiting(await world.ready()) == []
    await world.set("connections", "off")
    assert await world.use() == Refused(rule.OFF)
    unread = await rule.agent_use(
        _unreadable(), make_settings(), world.turn(), now=datetime.now(UTC)
    )
    assert unread == Refused(rule.UNCHECKED)


async def test_an_agent_whose_owner_s_account_is_gone_has_none_until_an_admin_names_one(
    world: World,
) -> None:
    """No owner yet is not "no owner at all": the row stays with no account, every reader sees no
    owner, and an admin gives it a new one or none. Its connections go on as before."""
    async with world.sessions.begin() as s:
        gone = await make_account(s, tenant=world.tenant)
        ids = (world.tenant.id, world.agent_id)
        await agent_owners.record_creator(
            s, tenant_id=ids[0], agent_id=ids[1], account_id=gone.id
        )  # fmt: skip
    await purge_account(sm=world.sessions, account_id=gone.id, doors=(), confirmation=None)
    async with world.sessions() as s:
        assert await agent_owners.ownerless(s, *ids)
        assert await agent_owners.owner_of(s, *ids) is None
        assert await agent_owners.owners_of_many(s, ids[0], [ids[1]]) == {}
        assert await agent_owners.owner_identities(s, ids[0], [ids[1]], platform="discord") == {}
        assert await agent_owners.with_owners(s, ids[0], [ids[1]]) == {ids[1]}, "it has a row"
        assert not await agent_owners.is_owner(s, *ids, world.asker.id)
    assert _keys(await world.ready()) == ["mine"]

    for owner in (world.asker.id, None):
        async with world.sessions.begin() as s:
            assert await agent_ownership.replace_agent_owners(
                s, tenant_id=ids[0], agent_id=ids[1], owner_account_id=owner,
                co_owner_account_ids=[], by_account_id=owner,
            )  # fmt: skip
        async with world.sessions() as s:
            assert not await agent_owners.ownerless(s, *ids)
            assert await agent_owners.is_owner(s, *ids, world.asker.id) is (owner is not None)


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


async def test_a_watch_report_runs_for_its_owner_as_that_watch(world: World) -> None:
    turn, watch_id = await _report_turn(world)
    assert turn.task == ("watch", str(watch_id))
    assert turn.person is not None and turn.person.account_id == world.asker.id
    assert not (turn.asks or turn.own or turn.asked)
    assert (await world.ready(turn)).how == rule.THEY_ARE_ASKED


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


async def test_a_helper_uses_what_the_person_who_asked_may_use_and_asks_them_nothing(
    world: World,
) -> None:
    now = datetime.now(UTC)
    turns: list[AgentTurn] = []
    async with world.sessions.begin() as s:
        asking: uuid.UUID | None = None
        for _ in ("the turn that asks", "its helper"):
            made = await create_origin(
                s, tenant_id=world.tenant.id, account_id=world.asker.id, platform=world.platform,
                parent_channel_id="dm:1", thread_id="dm:1", responder_ma_agent_id=AGENT,
                responder_name="Analyst", configuration_target_ma_agent_id=None,
                configuration_target_name=None, role=Role.USER, expires_at=now + timedelta(days=1),
                now=now, sender_foreign=False, shared_channel=False, attended=True,
                helper_of=asking,
            )  # fmt: skip
            made = made.model_copy(update={"human_invocation": True})
            place = of_turn(made, person=world.asker.id, asker_user_id="u1", held=None)
            turns.append(await rule.turn_of(s, made, place, now=now))
            asking = made.id
    own, helper = turns
    assert own.asks and not helper.asks
    assert helper.person == own.person
    assert _keys(await world.ready(helper)) == _keys(await world.ready(own)) != []


A_CHANNEL, B_CHANNEL = "100", "200"
OTHER = replace(ROOM, room_id=B_CHANNEL)


async def _keep(world: World, *keys: str, channels: list[str] | None) -> None:
    async with world.sessions.begin() as session:
        for key in keys:
            await store.set_only_in(
                session, tenant_id=world.tenant.id, connection_id=world.ids[key], channels=channels
            )


async def test_a_connection_works_everywhere_with_nothing_opened(world: World) -> None:
    """The default: no switch, no channel, no entry. Every team channel, private chat, the
    asker's own app and every kind of run have it."""
    await world.allow()
    for place in (ROOM, OTHER):
        use = await world.ready(world.turn(place))
        assert _keys(use) == ["all", "mail"], "what everyone has is listed"
        assert isinstance(use.find("mine"), Reach) and isinstance(use.find("named"), Reach)
    every = ["all", "mail", "mine", "named"]
    for turn in (world.turn(DM), world.in_an_app(), world.run(OTHER, task=("watch", "w1"))):
        use = await world.ready(turn)
        assert all(isinstance(use.find(key), Reach) for key in every), turn


@pytest.mark.parametrize("task", [None, ("watch", "w1"), ("routine", "r1"), ("workflow", "f1")])
@pytest.mark.parametrize("outsiders", [False, True])
async def test_what_is_kept_to_one_clients_channel_works_in_no_other(
    world: World, task: Any, outsiders: bool
) -> None:
    """A's connection, kept to A's channel with the switch on, never runs, is listed, is found by
    name or key, or is told of in B's channel: not for the team, nor in a run there."""
    await world.allow()
    await world.outside("all", "mine")
    await _keep(world, "all", "mine", channels=[A_CHANNEL])
    if outsiders:
        await world.outsiders_read(A_CHANNEL)
        await world.outsiders_read(B_CHANNEL)
    elsewhere = world.turn(OTHER) if task is None else world.run(OTHER, task=task)
    use = await world.ready(elsewhere)
    assert not {"all", "mine"} & set(_keys(use) + _waiting(use))
    nothing = _says(use, "nothing")
    for key in ("all", "mine"):
        said = _says(use, key)
        assert said == nothing if outsiders else said == rule.KEPT_TO_OTHERS.format(names=key)
    assert use.kept == () or not outsiders, "where people from outside read, no word of it"
    here = world.turn(ROOM) if task is None else world.run(ROOM, task=task)
    if outsiders and task is None:
        assert _keys(await world.ready(here)) == ["all", "mine"], "its own channel has it"


async def test_a_channel_names_only_what_everyone_there_has_that_is_kept_elsewhere(
    world: World,
) -> None:
    """In a team channel the closing line may tell of a kept one only if everyone there has it. A
    personal one and one shared with a named person are told of only when named."""
    await world.allow()
    await _keep(world, "all", "mine", "named", channels=[B_CHANNEL])
    use = await world.ready(world.turn(ROOM))
    assert not {"all", "mine", "named"} & set(_keys(use))
    said = use.closing or ""
    assert "all works only in other channels." in said
    assert "mine" not in said and "named" not in said
    for key in ("all", "mine", "named"):
        assert _says(use, key) == rule.KEPT_TO_OTHERS.format(names=key)


async def test_what_is_kept_to_one_clients_channel_is_for_none_from_outside_in_another(
    world: World,
) -> None:
    """People from outside, who have only what an entry for them or a share to everyone gives,
    get the connection in its channel and not in another one."""
    await world.outside("all")
    await world.outsiders_read(A_CHANNEL)
    await world.outsiders_read(B_CHANNEL)
    await _keep(world, "all", channels=[A_CHANNEL])
    asker = AgentTurn(replace(world.turn(ROOM).place, person=None), AGENT, person=None, asked=True)
    assert _keys(await world.ready(asker)) == ["all"]
    elsewhere = replace(asker, place=replace(asker.place, room_id=B_CHANNEL))
    use = await world.ready(elsewhere)
    assert _keys(use) == [] and _says(use, "all") == _says(use, "nothing")


async def test_a_page_people_from_outside_open_is_no_listed_channel(world: World) -> None:
    await world.allow()
    await world.outside("all")
    await _keep(world, "all", channels=[A_CHANNEL])
    team = world.turn(own=False, common=True, page="open")
    assert "all" in _keys(await world.ready(team)), "a page for the team only is no channel"
    outsiders = world.turn(own=False, common=True, page="outsiders")
    assert _keys(await world.ready(outsiders)) == []


async def test_the_last_channel_taken_off_leaves_it_in_none_not_everywhere(world: World) -> None:
    await world.allow()
    await world.outside("all", "mine")
    await world.outsiders_read(A_CHANNEL)
    await _keep(world, "all", "mine", channels=[A_CHANNEL])
    assert _keys(await world.ready(world.turn(ROOM))) == ["all", "mine"]
    await _keep(world, "all", "mine", channels=[])
    for place in (ROOM, OTHER, replace(ROOM, room_id="300")):
        use = await world.ready(world.turn(place))
        assert not {"all", "mine"} & set(_keys(use)), place
    for turn in (world.turn(DM), world.in_an_app()):
        assert "all" in _keys(await world.ready(turn)), "a private chat is no channel"
    await _keep(world, "all", "mine", channels=None)
    assert _keys(await world.ready(world.turn(ROOM))) == ["all", "mine"]


@pytest.mark.parametrize(
    ("platform", "channel"),
    [("discord", "100"), ("slack", "C0123"), ("teams", "19:abc@thread.tacv2")],
)
def test_the_limit_names_a_channel_by_the_id_the_place_has(platform: str, channel: str) -> None:
    place = replace(ROOM, platform=platform, room_id=channel, thread_id="9")
    kept = connection(only_in=(channel,))
    assert rule.works_in(kept, place, Room("open"))
    assert not rule.works_in(connection(only_in=("999",)), place, Room("open"))
    assert not rule.works_in(connection(only_in=()), place, Room("open"))
    assert rule.works_in(connection(), place, Room("outsiders")), "no limit, anywhere"
    own = replace(DM, platform=platform)
    assert rule.works_in(kept, own, Room("private"))
    assert not rule.works_in(kept, own, Room("outsiders"))
