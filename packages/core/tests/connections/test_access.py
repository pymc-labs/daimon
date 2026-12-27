"""Who reaches a connection and which agents are shared with whom, on a real database."""

from __future__ import annotations

import uuid
from datetime import timedelta
from typing import Any, cast

import pytest
from daimon.core._models import FeatureValue, Space, Tenant, WebPerson
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.connections.access import agents_shared, reachable, reached, shareable_agent
from daimon.core.connections.decide import decide_read
from daimon.core.connections.model import Actor, Person
from daimon.core.connections.views import audience_options
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import audience_facts, connection_approvals, workspace_members
from daimon.core.stores import connections as store
from daimon.core.stores import discord_raw_facts as raw_facts
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.connections import Audience, ConnectionRow, ShareRow
from daimon.core.stores.platform_names import KnownName, upsert_user_names
from daimon.core.stores.spaces import named_space_id, put_named_spaces, workspace_space_id
from daimon.core.stores.tenants import get_tenant
from daimon.testing import ma_agent
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    make_web_person,
    mark_principal_foreign,
)
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..stores.test_discord_raw_facts import FACTS
from .support import NOW

Sessions = async_sessionmaker[AsyncSession]
TEAM_MEMBER = "730000000000000001"  # holds the team role in FACTS
OTHER_ROLE = "710000000000000002"
ADDER = "730000000000000009"


class Workspace:
    """A workspace with an adder, a member of the `north` Space, an outsider and one connection."""

    tenant_id: uuid.UUID
    adder: Person
    member: Person
    outsider: Person
    connection: ConnectionRow

    async def share(
        self, sessions: Sessions, audience: Audience, *, to: Person | None = None,
        space: str | None = None, agent: uuid.UUID | None = None,
    ) -> ShareRow:  # fmt: skip
        async with sessions.begin() as s:
            return await store.add_share(
                s,
                tenant_id=self.tenant_id,
                connection_id=None if agent else self.connection.id,
                agent_id=agent,
                audience=audience,
                person_id=to.account_id if to else None,
                space_id=named_space_id(self.tenant_id, space) if space else None,
                requested_by=self.adder.account_id,
            )


async def _person(
    s: AsyncSession, tenant_id: uuid.UUID, tenant: Any, discord: str | None
) -> Person:
    account = await make_account(s, tenant=tenant)
    if discord is not None:
        await make_platform_principal(
            s, platform="discord", external_id=discord, tenant=tenant, account=account
        )
    return Person(tenant_id, account.id, "discord", discord or "none", None)


@pytest.fixture
async def workspace(committing_sessionmaker: Sessions) -> Workspace:
    world = Workspace()
    async with committing_sessionmaker.begin() as s:
        tenant = await make_tenant(s)
        world.tenant_id = tenant.id
        world.adder = await _person(s, tenant.id, tenant, ADDER)
        world.member = await _person(s, tenant.id, tenant, TEAM_MEMBER)
        world.outsider = await _person(s, tenant.id, tenant, None)
        s.add(Space(id=workspace_space_id(tenant.id), tenant_id=tenant.id, kind="workspace",
                    label="workspace"))  # fmt: skip
        generation = await audience_facts.publish_facts(
            s, tenant_id=tenant.id, rooms={}, now=NOW, fresh_until=NOW + timedelta(minutes=3)
        )
        await raw_facts.replace_raw_facts(
            s, tenant_id=tenant.id, facts=FACTS, generation=generation, now=NOW
        )
        world.connection = await store.create_connection(
            s, tenant_id=tenant.id, key="docs", name="Docs", url="https://docs.example.com/mcp",
            sign_in="none", signed_server=None, added_by=world.adder.account_id,
        )  # fmt: skip
    return world


async def _spaces(sessions: Sessions, world: Workspace, *, on: bool) -> None:
    """`north` (the team role) and `south` (another role) named; the switch On or left unset."""
    named = from_yaml_spaces(
        {"north": {"member_roles": [FACTS.guild_id and "710000000000000001"]},
         "south": {"member_roles": [OTHER_ROLE]}}
    )  # fmt: skip
    async with sessions.begin() as s:
        await set_access_policy(
            s, tenant_id=world.tenant_id, policy=TenantAccessPolicy.model_validate(named)
        )
        await put_named_spaces(
            s,
            tenant_id=world.tenant_id,
            rooms={n: () for n in cast("dict[str, Any]", named["spaces"])},
        )
        if on:
            s.add(FeatureValue(tenant_id=world.tenant_id, tier="workspace", key="spaces",
                               value="on", surface="cli"))  # fmt: skip


async def _reached(sessions: Sessions, world: Workspace, person: Person) -> list[tuple[str, bool]]:
    """What the person reaches, and whether they are asked before its first use."""
    return [(r.connection.key, r.needs_yes) for r in await reachable(sessions, person, now=NOW)]


async def test_whoever_a_share_names_reaches_it_and_is_asked_once(
    committing_sessionmaker: Sessions, workspace: Workspace
) -> None:
    w, s = workspace, committing_sessionmaker
    assert await _reached(s, w, w.adder) == [("docs", False)], "never asked for their own"
    assert await _reached(s, w, w.member) == await _reached(s, w, w.outsider) == []

    await w.share(s, "person", to=w.member)
    assert await _reached(s, w, w.member) == [("docs", True)], "at once"
    assert await _reached(s, w, w.outsider) == [], "a share to one person is not for others"
    await w.share(s, "everyone")
    yes = {"account_id": w.member.account_id, "connection_id": w.connection.id}
    async with s.begin() as session:
        await connection_approvals.approve(session, tenant_id=w.tenant_id, **yes)
    assert await _reached(s, w, w.member) == [("docs", False)]
    assert await _reached(s, w, w.outsider) == [("docs", True)], "a yes is one person's"

    async with s.begin() as session:
        for each in await store.list_shares(session, tenant_id=w.tenant_id):
            await store.drop_share(session, tenant_id=w.tenant_id, share_id=each.id)
    assert await _reached(s, w, w.member) == [], "a yes alone reaches nothing"
    await w.share(s, "everyone")
    assert await _reached(s, w, w.member) == [("docs", False)], "and it holds when shared again"

    async with s.begin() as session:
        await connection_approvals.stop(session, **yes)
    assert await _reached(s, w, w.member) == [("docs", True)], "stopped, so asked again"


async def test_who_added_it_is_named_only_to_whoever_is_still_to_be_asked(
    committing_sessionmaker: Sessions, workspace: Workspace
) -> None:
    w, s = workspace, committing_sessionmaker
    await w.share(s, "everyone")
    async with s.begin() as session:
        await upsert_user_names(
            session, tenant_id=w.tenant_id, platform="discord",
            names={ADDER: KnownName("Ana Adder")},
        )  # fmt: skip
    [mine], [theirs] = [await reachable(s, who, now=NOW) for who in (w.adder, w.member)]
    assert (mine.shared_by, theirs.shared_by) == ("", "Ana Adder")
    async with s.begin() as session:
        await store.set_preapproved(
            session, tenant_id=w.tenant_id, connection_id=w.connection.id, preapproved=True
        )
    [theirs] = await reachable(s, w.member, now=NOW)
    assert not theirs.needs_yes and theirs.shared_by == "", "an admin lets everyone in"


async def test_a_paused_connection_stays_in_reach_and_the_gate_refuses_it(
    committing_sessionmaker: Sessions, workspace: Workspace
) -> None:
    w, s = workspace, committing_sessionmaker
    await w.share(s, "person", to=w.member)
    async with s.begin() as session:
        await store.set_paused(
            session,
            tenant_id=w.tenant_id,
            connection_id=w.connection.id,
            paused=True,
            by=w.adder.account_id,
        )

    assert await _reached(s, w, w.outsider) == []
    for person in (w.adder, w.member):
        (found,) = await reachable(s, person, now=NOW)
        assert decide_read(found).code == "paused", "told it is paused, and refused"


async def test_a_workspace_that_names_no_space_opens_its_one_space_to_everyone(
    committing_sessionmaker: Sessions, workspace: Workspace
) -> None:
    w, s = workspace, committing_sessionmaker
    async with s.begin() as session:
        await store.add_share(
            session, tenant_id=w.tenant_id, connection_id=w.connection.id, audience="space",
            space_id=workspace_space_id(w.tenant_id), requested_by=None,
        )  # fmt: skip
        session.add(FeatureValue(tenant_id=w.tenant_id, tier="workspace", key="spaces",
                                 value="on", surface="cli"))  # fmt: skip

    assert await _reached(s, w, w.outsider) == [("docs", True)]


@pytest.mark.parametrize(
    ("spaces", "space", "member_reaches"),
    [
        ("on", "north", True),
        ("on", "south", False),  # a Space of another role
        ("off", "north", False),  # nothing says who belongs, so no one
        ("on", "gone", False),  # a Space that no longer exists
    ],
)
async def test_a_space_share_reaches_only_its_members_and_only_where_spaces_can_say_so(
    committing_sessionmaker: Sessions, workspace: Workspace, spaces: str, space: str,
    member_reaches: bool,
) -> None:  # fmt: skip
    w, s = workspace, committing_sessionmaker
    await _spaces(s, w, on=spaces == "on")
    await w.share(s, "space", space=space)

    assert bool(await _reached(s, w, w.member)) is member_reaches
    assert await _reached(s, w, w.outsider) == [], "someone outside every Space never"


async def _guest(
    sessions: Sessions, world: Workspace, how: str, discord: str = "730000000000000077"
) -> Person:
    """A person the workspace's team does not include, as Daimon came to know them."""
    async with sessions.begin() as s:
        tenant = await s.get(Tenant, world.tenant_id)
        account = await make_account(s, tenant=tenant)
        await make_platform_principal(
            s, platform="discord", external_id=discord, tenant=tenant, account=account
        )
        if how == "other organisation":
            await mark_principal_foreign(s, account_id=account.id)
        if how == "visitor":
            person = await make_web_person(s, tenant=tenant, account=account)
            await s.execute(
                update(WebPerson).where(WebPerson.id == person.id).values(kind="visitor")
            )
        if how in ("no internal role", "not listed"):
            await _internal_roles(s, world, discord if how == "no internal role" else None)
    return Person(world.tenant_id, account.id, "discord", discord)


async def _internal_roles(s: AsyncSession, world: Workspace, listed: str | None) -> None:
    """The server names its internal roles; the mirror lists the team member and `listed`."""
    await set_access_policy(
        s, tenant_id=world.tenant_id,
        policy=TenantAccessPolicy.model_validate({"internal_role_ids": ["710000000000000001"]}),
    )  # fmt: skip
    await workspace_members.upsert_member(
        s, tenant_id=world.tenant_id, platform_user_id=TEAM_MEMBER, is_admin=False, now=NOW,
        role_ids=["710000000000000001"],
    )  # fmt: skip
    if listed is not None:
        await workspace_members.upsert_member(
            s, tenant_id=world.tenant_id, platform_user_id=listed, is_admin=False, now=NOW,
            role_ids=[OTHER_ROLE],
        )  # fmt: skip


@pytest.mark.parametrize("how", ["other organisation", "visitor", "no internal role", "not listed"])
async def test_everyone_here_is_the_team_and_not_a_guest(
    committing_sessionmaker: Sessions, workspace: Workspace, how: str
) -> None:
    """A guest reaches nothing through an everyone share, and what is shared with them by name
    still reaches them. `not listed`: the server names internal roles and cannot say."""
    w, s = workspace, committing_sessionmaker
    shared_agent = uuid.uuid4()
    await w.share(s, "everyone")
    await w.share(s, "everyone", agent=shared_agent)
    guest = await _guest(s, w, how)

    assert await _reached(s, w, guest) == [], "the guest is not the team"
    assert await agents_shared(s, guest, now=NOW) == frozenset()
    await w.share(s, "person", to=guest)
    assert await _reached(s, w, guest) == [("docs", True)], "by name, a guest too"

    async with s.begin() as session:
        await _internal_roles(session, w, None)
    assert await _reached(s, w, w.member) == [("docs", True)], "the team member still reaches it"
    assert await agents_shared(s, w.member, now=NOW) == {shared_agent}


GUESTS = [("member", False), ("guest", True), ("not listed", None), ("row from before", None)]


@pytest.mark.parametrize("platform", ["slack", "teams"])
@pytest.mark.parametrize(("who", "recorded"), GUESTS)
async def test_everyone_here_is_what_the_member_list_says_is_not_a_guest(
    committing_sessionmaker: Sessions, who: str, recorded: bool | None, platform: str
) -> None:
    """A guest of the workspace, in one channel or several, and a person the list does not
    know or does not say about, reach nothing through an everyone share; one named still does."""
    s = committing_sessionmaker
    async with s.begin() as session:
        tenant = await make_tenant(session, platform=platform, workspace_id="T_ACCESS")
        adder = await _person(session, tenant.id, tenant, None)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=platform, external_id="U_PERSON", tenant=tenant, account=account
        )
        if who != "not listed":
            await workspace_members.upsert_member(
                session, tenant_id=tenant.id, platform_user_id="U_PERSON", is_admin=False,
                now=NOW, is_guest=recorded,
            )  # fmt: skip
        connection = await store.create_connection(
            session, tenant_id=tenant.id, key="docs", name="Docs", url="https://docs.example.com/mcp",
            sign_in="none", signed_server=None, added_by=adder.account_id,
        )  # fmt: skip
        await store.add_share(
            session, tenant_id=tenant.id, connection_id=connection.id, audience="everyone",
            requested_by=adder.account_id,
        )  # fmt: skip
        shared_agent = uuid.uuid4()
        await store.add_share(
            session, tenant_id=tenant.id, agent_id=shared_agent, audience="everyone",
            requested_by=adder.account_id,
        )  # fmt: skip
    person = Person(tenant.id, account.id, platform, "U_PERSON", None)
    team = who == "member"

    reached = [r.connection.key for r in await reachable(s, person, now=NOW)]
    assert reached == (["docs"] if team else []), f"{who}: got {reached}"
    assert await agents_shared(s, person, now=NOW) == ({shared_agent} if team else frozenset())

    async with s.begin() as session:
        await store.add_share(
            session, tenant_id=tenant.id, connection_id=connection.id, audience="person",
            person_id=account.id, requested_by=adder.account_id,
        )  # fmt: skip
    named = [r.connection.key for r in await reachable(s, person, now=NOW)]
    assert named == ["docs"], f"{who}: by name, a guest too"


async def test_a_slack_member_who_becomes_a_guest_and_back_follows_the_list(
    committing_sessionmaker: Sessions,
) -> None:
    s = committing_sessionmaker
    async with s.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id="T_FLIP")
        adder = await _person(session, tenant.id, tenant, None)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="slack", external_id="U_FLIP", tenant=tenant, account=account
        )
        connection = await store.create_connection(
            session, tenant_id=tenant.id, key="docs", name="Docs", url="https://docs.example.com/mcp",
            sign_in="none", signed_server=None, added_by=adder.account_id,
        )  # fmt: skip
        await store.add_share(
            session, tenant_id=tenant.id, connection_id=connection.id, audience="everyone",
            requested_by=adder.account_id,
        )  # fmt: skip
    person = Person(tenant.id, account.id, "slack", "U_FLIP", None)
    found: list[bool | None] = []
    for guest in (False, True, False, None):  # None: an event that says nothing about it
        async with s.begin() as session:
            await workspace_members.upsert_member(
                session, tenant_id=tenant.id, platform_user_id="U_FLIP", is_admin=False,
                now=NOW, is_guest=guest,
            )  # fmt: skip
        found.append(bool(await reachable(s, person, now=NOW)))

    assert found == [True, False, True, True], "an event that says nothing leaves the last answer"


async def test_an_agent_share_reaches_the_same_people_by_the_same_rule(
    committing_sessionmaker: Sessions, workspace: Workspace
) -> None:
    w, s = workspace, committing_sessionmaker
    shared, to_all = uuid.uuid4(), uuid.uuid4()
    await w.share(s, "person", to=w.member, agent=shared)
    await w.share(s, "everyone", agent=to_all)

    assert await agents_shared(s, w.member, now=NOW) == {shared, to_all}
    assert await agents_shared(s, w.outsider, now=NOW) == {to_all}


def test_an_agent_that_belongs_to_a_channel_or_to_roles_cannot_be_shared() -> None:
    free, home, roled, runs_in = (ma_agent(name=n) for n in ("free", "home", "roled", "limited"))
    policy = TenantAccessPolicy.model_validate(
        {
            "channel_rules": {"C_HOME": {"readers": "own", "writers": "own"}},
            "agent_rules": {
                "home": {"runs_in": ["C_HOME"]},
                "limited": {"runs_in": ["C_A", "C_B"]},
                "roled": {"invoker_role_ids": ["710000000000000001"]},
            },
        }
    )

    assert shareable_agent(policy, free) is None
    assert shareable_agent(policy, runs_in) is None, "kept to channels, so shared for the hub only"
    assert "belongs to one channel" in (shareable_agent(policy, home) or "")
    assert "limited to certain roles" in (shareable_agent(policy, roled) or "")


@pytest.mark.parametrize(
    ("spaces", "audience", "minutes", "unread"),
    [
        ("on", "space", 0, False),
        ("on", "space", 4, True),  # the stored facts are past their freshness
        ("on", "everyone", 4, False),  # nothing here is a Space's, so nothing is missing
        ("off", "space", 4, False),  # nobody is in a Space, and that will not pass
    ],
)
async def test_a_reach_says_when_the_persons_spaces_cannot_be_read_for_now(
    committing_sessionmaker: Sessions, workspace: Workspace, spaces: str, audience: str,
    minutes: int, unread: bool,
) -> None:  # fmt: skip
    w, s = workspace, committing_sessionmaker
    await _spaces(s, w, on=spaces == "on")
    await w.share(s, audience, space="south" if audience == "space" else None)

    found = await reached(s, w.member, now=NOW + timedelta(minutes=minutes))
    assert found.spaces_unread is unread, "the same whether or not the Space is theirs"


async def test_a_share_may_name_people_met_in_chat_and_a_member_only_the_spaces_they_are_in(
    committing_sessionmaker: Sessions, workspace: Workspace
) -> None:
    w, s = workspace, committing_sessionmaker
    await _spaces(s, w, on=True)
    async with s.begin() as session:
        tenant = await get_tenant(session, w.tenant_id)
        joined = await make_web_person(session, tenant=tenant, display_name="Ada Web")
        met = await make_platform_principal(
            session, platform="discord", external_id="u-9", tenant=tenant
        )
        await upsert_user_names(
            session, tenant_id=w.tenant_id, platform="discord", names={"u-9": KnownName("Bo Chat")}
        )
    admin = await audience_options(s, Actor(w.adder, admin=True), query="", limit=50, now=NOW)
    member = await audience_options(s, Actor(w.member, admin=False), query="", limit=50, now=NOW)

    assert {account: name for account, name in admin.people} == {
        joined.account_id: "Ada Web",
        met.account_id: "Bo Chat",
    }, "people from the web app and from chat are both named"
    assert sorted(name for _, name in admin.spaces) == ["north", "south"]
    assert [name for _, name in member.spaces] == ["north"], "a member sees only their Spaces"
    assert admin.everyone and member.everyone, "the team may share with everyone"
    guest = await _guest(s, w, "no internal role")
    seen = await audience_options(s, Actor(guest, admin=False), query="", limit=50, now=NOW)
    assert (seen.everyone, seen.spaces) == (False, ()), "a guest names people only"
    assert seen.people == member.people
