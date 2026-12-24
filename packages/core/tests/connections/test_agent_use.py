"""Which connections an agent may use in a turn. The numbers are the claims each test guards."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any

import pytest
from daimon.core import agent_ownership
from daimon.core.call_place import CallPlace
from daimon.core.channel_audience import ChannelAudience
from daimon.core.connections import agent_use as rule
from daimon.core.connections.agent_use import AgentTurn, AgentUse, Room, RoomKind
from daimon.core.connections.model import Person, Reach, Refused
from daimon.core.connections.requests import forget_left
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
from daimon.core.stores import agent_owners, connection_consents, web_roles
from daimon.core.stores import connection_agent_people as agent_people
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.connections import Audience, ShareRow, SignIn
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.shared_channels import mark_channel_shared
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    mark_principal_foreign,
)
from daimon.testing.shared_helpers import settings as make_settings
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .support import NOW, connection

Sessions = async_sessionmaker[AsyncSession]
HERE, ELSEWHERE = uuid.uuid4(), uuid.uuid4()
AGENT = "agent_01Helper"
OPERATION = Operation("", "reports", "", listing=True)


def _share(audience: Audience, space: uuid.UUID | None = None) -> ShareRow:
    return ShareRow(
        id=uuid.uuid4(), tenant_id=uuid.uuid4(), connection_id=uuid.uuid4(), agent_id=None,
        audience=audience, person_id=None, space_id=space, state="approved", requested_by=None,
        decided_by=None, decided_at=None, created_at=NOW,
    )  # fmt: skip


def _reach(*shares: ShareRow, sign_in: SignIn = "key", given: bool = False, **more: Any) -> Reach:
    conn = connection().model_copy(update={"sign_in": sign_in})
    return Reach(conn, tester=not shares, shares=shares, given=given, **more)


EVERYONE, THIS_SPACE = _share("everyone"), _share("space", HERE)
ROOMS: tuple[RoomKind, ...] = ("private", "space", "open", "outsiders", "unreadable")
PRIVATE = ("run", "private", "private", "refuse", "try_again")
GIVEN = ("run", "run", "run", "refuse", "run")
GIVEN_OWN = ("run", "run", "run", "refuse", "try_again")
SIGNER = Person(uuid.uuid4(), uuid.uuid4(), "discord", "u1")


@pytest.mark.parametrize(
    ("reach", "answers"),
    [
        (_reach(), PRIVATE),
        (_reach(_share("person")), PRIVATE),
        (_reach(THIS_SPACE), ("run", "run", "private", "refuse", "try_again")),
        (_reach(_share("space", ELSEWHERE)), PRIVATE),
        (_reach(EVERYONE), ("run", "run", "run", "refuse", "try_again")),
        (_reach(_share("person"), THIS_SPACE), ("run", "run", "private", "refuse", "try_again")),
        (_reach(EVERYONE, THIS_SPACE, sign_in="person"), PRIVATE),
        (_reach(EVERYONE, sign_in="signed"), PRIVATE),
        (_reach(given=True), GIVEN),
        (_reach(sign_in="person", given=True, signer=SIGNER), GIVEN_OWN),
        (_reach(given=True, outside=True), ("run",) * 5),
        (
            _reach(sign_in="signed", given=True, outside=True, signer=SIGNER),
            ("run", "run", "run", "run", "try_again"),
        ),
        (_reach(sign_in="person", given=True, outside=True), GIVEN_OWN),
    ],
    ids=[
        "only me", "named people", "that Space", "another Space", "everyone", "two shares",
        "own sign-in", "signed", "given", "given, own sign-in", "given, outside",
        "given, outside, a member's sign-in", "given, outside, no sign-in for the agent",
    ],
)  # fmt: skip
def test_every_connection_in_every_room(reach: Reach, answers: tuple[str, ...]) -> None:
    """Claims 6 and 7: the table of who may read what an agent looks up."""
    rooms = [Room(kind, HERE if kind == "space" else None) for kind in ROOMS]
    assert tuple(rule.room_answer(reach, room) for room in rooms) == answers


@pytest.mark.parametrize(
    ("sign_in", "by_key", "signs"),
    [
        ("person", True, True),
        ("signed", False, True),
        ("signed", True, False),
        ("key", False, False),
    ],
)
def test_whose_sign_in_an_agent_chat_may_use(sign_in: SignIn, by_key: bool, signs: bool) -> None:
    """An agent key is not proof of one person, so it names nobody to a signed server."""
    place = CallPlace(SIGNER.tenant_id, "handle", "mcp", "personal", SIGNER.account_id, None, None)
    turn = AgentTurn(place, AGENT, signer=SIGNER, by_key=by_key)
    assert turn.signs_in(_reach(sign_in=sign_in).connection) == (SIGNER if signs else None)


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


@pytest.mark.parametrize(
    "change",
    [
        {"entry": "routine"},
        {"entry": "handle"},
        {"attended": False},
        {"person": uuid.uuid4()},
        {"person": None},
        {"tenant_id": uuid.uuid4()},
    ],
)
def test_only_the_person_asking_in_the_turn_is_named(change: dict[str, Any]) -> None:
    """Claim 1: not the agent's owner, the session's owner or an earlier asker."""
    assert ROOM.person is not None
    person = Person(ROOM.tenant_id, ROOM.person, "discord", "u1")
    assert AgentTurn(ROOM, AGENT, person, "t").consent is not None, "the asker is"
    with pytest.raises(ValueError, match="only the person"):
        AgentTurn(replace(ROOM, **change), AGENT, person, "t")
    with pytest.raises(ValueError, match="only the person"):
        AgentTurn(ROOM, AGENT, person, "")


@dataclass
class World:
    """An asker who added `mine`, with `all` shared with everyone and `held` given to the agent."""

    sessions: Sessions
    tenant: Any
    asker: Any
    platform: str = "discord"

    @property
    def agent_id(self) -> uuid.UUID:
        return derive_agent_uuid(tenant_id=self.tenant.id, ma_agent_id=AGENT)

    def turn(self, place: CallPlace = DM, *, asked: bool = True, own: bool = True) -> AgentTurn:
        place = replace(
            place, tenant_id=self.tenant.id, person=self.asker.id, platform=self.platform
        )
        person = Person(self.tenant.id, self.asker.id, self.platform, "u1")
        if not asked:
            return AgentTurn(replace(place, entry="routine", attended=False), AGENT, signer=person)
        return AgentTurn(place, AGENT, person, "t", own=own, signer=person)

    async def use(self, turn: AgentTurn | None = None) -> AgentUse | Refused:
        return await rule.agent_use(
            self.sessions, make_settings(), turn or self.turn(), now=datetime.now(UTC)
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

    async def allow(self) -> None:
        consent = self.turn().consent
        assert consent is not None
        async with self.sessions.begin() as session:
            await connection_consents.allow(session, consent)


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
                sign_in="none", signed_server=None, added_by=asker.id if key == "mine" else None,
            )
            for key in ("mine", "all", "held")
        }  # fmt: skip
        await store.add_share(
            s, tenant_id=tenant.id, connection_id=made["all"].id, audience="everyone",
            state="approved", requested_by=None,
        )  # fmt: skip
        await store.give_agent(
            s, tenant_id=tenant.id, connection_id=made["held"].id, agent_id=AGENT, name="held",
            given_by=None,
        )  # fmt: skip
    world = World(committing_sessionmaker, tenant, asker, platform)
    await world.set("connections", "on")
    return world


def _keys(use: AgentUse) -> list[str]:
    return sorted(reach.connection.key for reach in use.usable)


def _says(use: AgentUse, key: str) -> str:
    found = use.find(key)
    assert isinstance(found, Refused), f"{key} is usable"
    return found.text


async def test_before_the_yes_every_name_gets_the_same_answer(world: World) -> None:
    use = await world.ready()
    assert (_keys(use), use.note) == (["held"], rule.ASK_FIRST), "what was given needs no yes"
    assert {_says(use, key) for key in ("mine", "all", "nothing")} == {rule.ASK_FIRST}
    await world.allow()
    use = await world.ready()
    assert (_keys(use), use.note) == (["all", "held", "mine"], None)
    assert _says(use, "nothing") == rule.UNKNOWN


async def test_a_guest_of_another_organisation_gets_nothing_shared_with_everyone(
    any_world: World,
) -> None:
    """Claim 2 in chat: what is shared with everyone here is the team's, not a guest's."""
    world = any_world
    await world.allow()
    assert "all" in _keys(await world.ready()), "the team asks"
    async with world.sessions.begin() as s:
        await mark_principal_foreign(s, account_id=world.asker.id)
    use = await world.ready()
    assert _keys(use) == ["held", "mine"], "their own and the agent's, not the team's"
    assert _says(use, "all") == rule.UNKNOWN, "nor is its name known to them"


async def test_a_room_never_names_what_only_the_person_has(any_world: World) -> None:
    """Claim 6: the list, its note and a guess by name say nothing about `mine`. A shared
    channel (a Slack Connect channel on Slack) is read by outsiders."""
    world = any_world
    await world.allow()
    use = await world.ready(world.turn(ROOM))
    assert (_keys(use), use.note) == (["all", "held"], rule.ROOM_NOTE)
    assert _says(use, "mine") == _says(use, "nothing") == rule.PRIVATE_ONLY
    assert "mine" not in repr(use), "nor does a log line of it"
    async with world.sessions.begin() as s:
        await mark_channel_shared(
            s,
            tenant_id=world.tenant.id,
            platform=world.platform,
            channel_id="100",
            source="platform",
        )
    use = await world.ready(world.turn(ROOM))
    assert (_keys(use), use.note) == ([], rule.OUTSIDERS), "people from outside read it"
    use = await world.ready(world.turn(DM))
    assert (_keys(use), use.note) == (["all", "held", "mine"], None), "a direct message is private"


async def test_a_room_that_cannot_be_read_is_not_open(world: World) -> None:
    """Claim 8: mode On with no room facts. Only what the agent was given runs."""
    await world.allow()
    await world.set("audience_hold", "on")
    use = await world.ready(world.turn(ROOM))
    assert (_keys(use), use.note) == (["held"], rule.TRY_AGAIN)
    assert _says(use, "all") == rule.TRY_AGAIN


async def test_with_nobody_asking_only_given_connections_run(world: World) -> None:
    """Claim 1: a routine never uses its owner's connections, with On or an old yes."""
    await world.allow()
    await world.set("agent_connections", "on")
    use = await world.ready(world.turn(ROOM, asked=False))
    assert (_keys(use), use.note) == (["held"], rule.NOBODY)


async def _give(world: World, key: str, name: str, **more: Any) -> uuid.UUID:
    """One more connection the agent was given, which it calls `name`."""
    given_by = more.pop("given_by", None)
    values = {"sign_in": "none", "url": f"https://{key}.example.com/mcp"} | more
    async with world.sessions.begin() as s:
        conn = await store.create_connection(
            s, tenant_id=world.tenant.id, key=key, name=key, signed_server=None, added_by=None,
            **values,
        )  # fmt: skip
        await store.give_agent(
            s, tenant_id=world.tenant.id, connection_id=conn.id, agent_id=AGENT, name=name,
            given_by=given_by,
        )  # fmt: skip
    return conn.id


async def test_a_given_own_sign_in_is_only_that_of_who_the_turn_runs_for(world: World) -> None:
    """A person's yes is for one agent and themselves; another's never stands in."""
    mail = await _give(world, "mail", "mail", sign_in="person")

    async def signer(turn: AgentTurn) -> uuid.UUID | None:
        found = (await world.ready(turn)).find("mail")
        assert isinstance(found, Reach), "listed, so that the agent can say to sign in"
        return found.signer and found.signer.account_id

    async def yes(agent_id: str, account_id: uuid.UUID) -> None:
        async with world.sessions.begin() as s:
            await agent_people.allow(
                s, tenant_id=world.tenant.id, connection_id=mail, agent_id=agent_id,
                account_id=account_id,
            )  # fmt: skip

    async with world.sessions.begin() as s:
        other = await make_account(s, tenant=world.tenant)
    await yes(AGENT, other.id)
    await yes("agent_other", world.asker.id)
    assert await signer(world.turn(ROOM)) is None, "a yes of someone else, or to another agent"
    await yes(AGENT, world.asker.id)
    assert await signer(world.turn(ROOM)) == world.asker.id
    assert await signer(world.turn(ROOM, asked=False)) == world.asker.id, "a routine's owner"
    assert await signer(replace(world.turn(ROOM), signer=None)) is None, "a shared hosted thread"
    async with world.sessions.begin() as s:
        await store.ungive_agent(s, tenant_id=world.tenant.id, connection_id=mail, agent_id=AGENT)
        await store.give_agent(
            s, tenant_id=world.tenant.id, connection_id=mail, agent_id=AGENT, name="mail",
            given_by=None,
        )  # fmt: skip
    assert await signer(world.turn(ROOM)) is None, "taking it back ended every yes"


async def test_who_gave_a_connection_tries_it_only_in_a_turn_they_began(world: World) -> None:
    await _give(world, "wiki", "wiki", given_by=world.asker.id)

    async def tester(turn: AgentTurn, name: str = "wiki") -> bool:
        found = (await world.ready(turn)).find(name)
        assert isinstance(found, Reach)
        return found.tester

    assert await tester(world.turn())
    assert not await tester(world.turn(), "held"), "someone else gave this one"
    assert not await tester(world.turn(own=False)), "a hand-off or a page's question"
    assert not await tester(world.turn(asked=False)), "their own routine"


async def test_the_agent_s_name_for_a_server_is_its_handle(world: World) -> None:
    """Also where two have one address, and where the person has another by that name."""
    await _give(world, "tracker-a", "tracker", url="https://tracker.example.com/mcp")
    await _give(world, "tracker-b", "mine", url="https://tracker.example.com/mcp")
    await world.allow()
    use = await world.ready()
    assert {r.handle: r.connection.key for r in use.usable} == {
        "held": "held", "tracker": "tracker-a", "mine": "tracker-b", "mine-yours": "mine",
        "all": "all",
    }  # fmt: skip


async def test_outside_lets_a_given_connection_run_where_outsiders_read(world: World) -> None:
    ids = {"tenant_id": world.tenant.id, "agent_id": AGENT}
    wiki = await _give(world, "wiki", "wiki")
    held = replace(world.turn(replace(ROOM, held="100")), person=None, own=False)
    for outside, listed in ((True, ["wiki"]), (False, [])):
        async with world.sessions.begin() as s:
            await store.set_agent_outside(s, **ids, connection_id=wiki, outside=outside)
        use = await world.ready(held)
        assert _keys(use) == listed, "and never the one no admin allowed"
        assert use.note == (rule.OUTSIDE_ONLY if outside else rule.OUTSIDERS)


async def test_blocked_or_off_or_unreadable_uses_nothing(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Claim 10: also what the agent was given. A yes does not outlive the block."""
    await world.allow()
    await world.set("agent_connections", "off")
    assert await world.use() == Refused(rule.OFF)
    await world.set("agent_connections", "ask")
    assert (await world.ready()).note == rule.ASK_FIRST, "people are asked again"
    await world.set("connections", "off")
    assert await world.use() == Refused(rule.OFF)

    async def broken(*_: object, **__: object) -> None:
        raise RuntimeError("database")

    monkeypatch.setattr(rule, "resolve_features", broken)
    assert await world.use() == Refused(rule.UNCHECKED)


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
    assert (await world.ready()).allowed, "an agent with no owner is only admins' to change"
    await _own(world, how, role, web_admin=web_admin)
    use = await world.ready()
    assert (use.allowed, use.note) == ((True, None) if counts else (False, rule.ASK_FIRST))


async def test_on_acts_as_ask_first_in_a_turn_another_agent_s_text_began(world: World) -> None:
    """Claim 9: a handed-over task is not the person's message; a yes they gave still counts."""
    await world.set("agent_connections", "on")
    handed = world.turn(own=False)
    assert (await world.ready(handed)).note == rule.ASK_FIRST
    await world.allow()
    assert (await world.ready(handed)).allowed


@pytest.mark.parametrize("how", ["owner", "co-owner"])
async def test_on_set_for_a_members_agent_never_counts_for_their_going(
    world: World, how: str
) -> None:
    """Claim 9: with the owner erased, or gone from the workspace, it still asks first."""
    await world.set("agent_connections", "on")
    who = await _own(world, how, Role.USER)
    async with world.sessions.begin() as s:
        await forget_left(s, tenant_id=world.tenant.id, platform="discord", user_ids=["u2"])
    assert not (await world.ready()).allowed, "who left is its owner still, and no admin"
    await purge_account(sm=world.sessions, account_id=who, doors=(), confirmation=None)
    use = await world.ready()
    assert (use.allowed, use.note) == (False, rule.ASK_FIRST)


async def test_an_owner_whose_account_is_gone_leaves_an_agent_that_asks_until_an_admin_names_one(
    world: World,
) -> None:
    """Claim 9: no owner yet is not "no owner at all". The row stays with no account, On does
    not count, every reader sees no owner, and an admin gives it a new one or none."""
    gone = await _own(world, "owner", Role.ADMIN)
    await world.set("agent_connections", "on")
    assert (await world.ready()).allowed, "its owner is an admin"
    await purge_account(sm=world.sessions, account_id=gone, doors=(), confirmation=None)
    await world.set("agent_connections", "on")
    use = await world.ready()
    assert (use.allowed, use.note) == (False, rule.ASK_FIRST), "an admin has to name an owner"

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
    assert (await world.ready()).allowed, "named an admin"
    async with world.sessions() as s:
        assert not await agent_owners.ownerless(s, world.tenant.id, world.agent_id)
        assert await agent_owners.is_owner(s, world.tenant.id, world.agent_id, world.asker.id)


async def test_an_admin_who_names_no_owner_returns_the_agent_to_the_admins(world: World) -> None:
    gone = await _own(world, "owner", Role.USER)
    await purge_account(sm=world.sessions, account_id=gone, doors=(), confirmation=None)
    await world.set("agent_connections", "on")
    assert not (await world.ready()).allowed
    async with world.sessions.begin() as s:
        changed = await agent_ownership.replace_agent_owners(
            s, tenant_id=world.tenant.id, agent_id=world.agent_id, owner_account_id=None,
            co_owner_account_ids=[], by_account_id=None,
        )  # fmt: skip
    assert changed
    async with world.sessions() as s:
        assert not await agent_owners.ownerless(s, world.tenant.id, world.agent_id)
    assert (await world.ready()).allowed, "no row at all is the admins' own"


async def test_on_ends_when_a_co_owner_stops_being_an_admin_or_cannot_be_read(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Claim 9, at the next use, whatever the owner is."""
    await world.set("agent_connections", "on")
    async with world.sessions.begin() as s:
        await agent_owners.record_creator(
            s, tenant_id=world.tenant.id, agent_id=world.agent_id, account_id=world.asker.id
        )
        await set_role(s, world.asker.id, Role.ADMIN)
    co_owner = await _own(world, "co-owner", Role.ADMIN)
    assert (await world.ready()).allowed
    async with world.sessions.begin() as s:
        await set_role(s, co_owner, Role.USER)
    assert not (await world.ready()).allowed, "demoted"

    async def broken(*_: object, **__: object) -> None:
        raise RuntimeError("database")

    async with world.sessions.begin() as s:
        await set_role(s, co_owner, Role.ADMIN)
    monkeypatch.setattr(rule, "role_of_account", broken)
    assert (await world.ready()).note == rule.ASK_FIRST, "unreadable"
