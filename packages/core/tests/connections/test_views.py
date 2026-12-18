"""What a list and one connection's screen show each reader: who sees which connection, who
sees its shares, every tool and the agents that hold it, and what the server is asked."""

from __future__ import annotations

import uuid
from dataclasses import replace
from types import SimpleNamespace

import pytest
from daimon.core.config import McpIdentitySettings, SignedIdentityServer
from daimon.core.connections import views
from daimon.core.connections.model import Actor, Person, shown_address, shown_host
from daimon.core.connections.views import detail, listing
from daimon.core.stores import connection_requests as requests
from daimon.core.stores import connections as store
from daimon.core.stores.platform_names import KnownName, upsert_user_names
from daimon.core.stores.spaces import put_named_spaces, space_ids
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_platform_principal, make_web_person
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .support import connection
from .test_calls import NOW, SKILL_URI, Scene, Server


@pytest.fixture
def scene(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> Scene:
    return Scene(committing_sessionmaker, Server())


@pytest.mark.parametrize(
    ("signed_server", "admin", "adder", "host", "whole"),
    [
        (None, False, False, "docs.example.com", False),
        (None, False, True, "docs.example.com", True),
        (None, True, False, "docs.example.com", True),
        ("data", True, True, "data", False),
    ],
)
def test_only_who_manages_reads_the_whole_address_and_nobody_an_operator_s(
    signed_server: str | None, admin: bool, adder: bool, host: str, whole: bool
) -> None:
    """An address can carry a key, and an operator's server's address is the operator's."""
    reader = Person(uuid.uuid4(), uuid.uuid4(), "discord", "u-1")
    conn = connection(added_by=reader.account_id if adder else None).model_copy(
        update={"signed_server": signed_server}
    )

    assert shown_host(conn) == host
    assert shown_address(Actor(reader, admin), conn) == (conn.url if whole else None)


async def _second_connection(scene: Scene) -> store.ConnectionRow:
    """One the colleague added and nobody else reaches."""
    async with scene.sessions.begin() as session:
        return await store.create_connection(
            session,
            tenant_id=scene.conn.tenant_id,
            key="wiki",
            name="Wiki",
            url="https://wiki.example.com/mcp",
            sign_in="none",
            signed_server=None,
            added_by=scene.colleague.account_id,
        )


async def test_a_list_holds_what_the_reader_reaches_and_shares_only_for_who_manages(
    scene: Scene,
) -> None:
    await scene.build()
    await scene.share_with_everyone()
    wiki = await _second_connection(scene)

    adder = await listing(scene.sessions, Actor(scene.adder, admin=False), now=NOW)
    member = await listing(scene.sessions, Actor(scene.colleague, admin=False), now=NOW)
    admin = await listing(scene.sessions, Actor(scene.colleague, admin=True), now=NOW)

    assert [e.connection.key for e in adder] == ["docs"], "the other connection is not theirs"
    assert [e.connection.key for e in member] == ["docs", "wiki"]
    assert [e.connection.key for e in admin] == ["docs", "wiki"]
    assert [(e.mine, len(e.shares)) for e in adder] == [(True, 1)]
    assert [(e.mine, len(e.shares)) for e in member] == [(False, 0), (True, 0)]
    assert [(e.mine, len(e.shares)) for e in admin] == [(False, 1), (True, 0)]
    assert all(e.status == "ready" for e in adder) and wiki.key == "wiki"


async def test_a_reader_who_only_reaches_a_connection_sees_it_ready_unless_paused(
    scene: Scene,
) -> None:
    await scene.build()
    await scene.share_with_everyone()
    await scene.approve("search", "read")  # "delete" still waits
    reader = Actor(scene.colleague, admin=False)

    (adder,) = await listing(scene.sessions, Actor(scene.adder, admin=False), now=NOW)
    (member,) = await listing(scene.sessions, reader, now=NOW)
    async with scene.sessions.begin() as session:
        await store.set_paused(
            session, tenant_id=scene.conn.tenant_id, connection_id=scene.conn.id, paused=True
        )
    (paused,) = await listing(scene.sessions, reader, now=NOW)

    assert (adder.status, member.status, paused.status) == ("review", "ready", "paused")


async def test_one_connection_is_shown_fresh_and_only_as_much_as_the_reader_may_use(
    scene: Scene,
) -> None:
    await scene.build()
    await scene.share_with_everyone()
    await scene.approve("search", "read")
    async with scene.sessions.begin() as session:
        await store.give_agent(
            session, tenant_id=scene.conn.tenant_id, connection_id=scene.conn.id,
            agent_id="agent_1", given_by=scene.adder.account_id,
        )  # fmt: skip

    owner = await detail(scene.deps, Actor(scene.adder, admin=False), scene.conn.id)
    member = await detail(scene.deps, Actor(scene.colleague, admin=False), scene.conn.id)

    assert owner is not None and member is not None
    assert [(t.name, t.state) for t in owner.tools] == [
        ("delete", "waiting"),
        ("search", "approved"),
    ]
    assert [s.uri for s in owner.skills] == [SKILL_URI] and owner.agents == ("agent_1",)
    assert owner.knowledge == member.knowledge == (("FAQ", "docs://faq"),)
    assert (owner.can_edit, owner.can_review) == (True, False)
    assert [t.name for t in member.tools] == ["search"], "only what they may use now"
    assert member.skills == () and member.agents == ()
    assert (member.can_edit, member.can_resume, member.entry.shares) == (False, False, ())
    assert scene.server.methods.count("tools/list") == 1, "the listing was asked once"


async def test_a_connection_the_reader_does_not_reach_is_hidden_or_shown_without_asking(
    scene: Scene,
) -> None:
    await scene.build()
    wiki = await _second_connection(scene)

    outsider = await detail(scene.deps, Actor(scene.adder, admin=False), wiki.id)
    missing = await detail(scene.deps, Actor(scene.adder, admin=True), uuid.uuid4())
    admin = await detail(scene.deps, Actor(scene.adder, admin=True), wiki.id)

    assert outsider is None and missing is None
    assert admin is not None and admin.can_edit and admin.can_review
    assert scene.server.methods == [], "an admin who does not reach it does not ask the server"


async def test_a_missing_sign_in_is_noted_and_an_open_request_and_a_pause_are_shown(
    scene: Scene,
) -> None:
    await scene.build(sign_in="person")
    async with scene.sessions.begin() as session:
        await requests.open_request(
            session, tenant_id=scene.conn.tenant_id, kind="changes",
            connection_id=scene.conn.id, payload={"changes": "allowed"},
            requested_by=scene.adder.account_id,
        )  # fmt: skip
    actor = Actor(scene.adder, admin=False)

    signed_out = await detail(scene.deps, actor, scene.conn.id)
    async with scene.sessions.begin() as session:
        await store.set_paused(
            session, tenant_id=scene.conn.tenant_id, connection_id=scene.conn.id, paused=True
        )
    paused = await detail(scene.deps, actor, scene.conn.id)

    assert signed_out is not None and paused is not None
    assert (signed_out.signed_in, signed_out.requested_changes) == (False, "allowed")
    assert signed_out.note == "Sign in to Docs first." and not signed_out.can_resume
    assert paused.note is not None and "paused" in paused.note, "the refusal is told in words"
    assert paused.can_resume and paused.entry.status == "paused"


async def test_the_door_sign_in_is_offered_only_where_personal_sign_in_is_set_up(
    scene: Scene,
) -> None:
    assert not views.door_offered(scene.deps), "a deployment with no personal sign-in offers none"
    ready = SimpleNamespace(ready=True)
    assert views.door_offered(
        replace(scene.deps, upstream=replace(scene.deps.upstream, route=ready))
    )  # pyright: ignore[reportArgumentType]


async def test_an_admin_is_offered_the_signed_servers_open_to_their_workspace(
    scene: Scene,
) -> None:
    await scene.build()
    servers = [
        SignedIdentityServer(
            name=name,
            url="https://data.example.com/mcp",
            issuer="i",
            audience="a",
            direct_calls=direct,
            workspaces=frozenset({workspace}),
        )  # fmt: skip
        for name, direct, workspace in (
            ("open", True, "discord:g-1"),
            ("closed", False, "discord:g-1"),
            ("elsewhere", True, "discord:g-2"),
        )
    ]
    identity = McpIdentitySettings(servers=servers)
    deps = replace(scene.deps, upstream=replace(scene.deps.upstream, identity=identity))
    person = replace(scene.adder, workspace_id="g-1")

    assert views.signed_servers(deps, Actor(person, admin=True)) == ("open",)
    assert views.signed_servers(deps, Actor(person, admin=False)) == (), "members pick none"


async def test_a_share_may_name_people_met_in_chat_and_a_member_only_the_spaces_they_are_in(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    await scene.build()
    tenant_id = scene.conn.tenant_id
    async with scene.sessions.begin() as session:
        joined = await make_web_person(
            session, tenant=await get_tenant(session, tenant_id), display_name="Ada Web"
        )
        met = await make_platform_principal(
            session, platform="discord", external_id="u-9", tenant=await get_tenant(session, tenant_id)
        )  # fmt: skip
        await upsert_user_names(
            session, tenant_id=tenant_id, platform="discord",
            names={"u-9": KnownName("Bo Chat")},
        )  # fmt: skip
        await put_named_spaces(session, tenant_id=tenant_id, rooms={"Data": [], "Sales": []})
        ids = await space_ids(session, tenant_id=tenant_id)

    async def belong(*_args: object) -> frozenset[uuid.UUID]:
        return frozenset({ids.named["Data"]})

    monkeypatch.setattr(views, "spaces_of", belong)
    admin = await views.audience_options(
        scene.sessions, Actor(scene.adder, admin=True), query="", limit=50, now=NOW
    )
    member = await views.audience_options(
        scene.sessions, Actor(scene.adder, admin=False), query="", limit=50, now=NOW
    )

    assert {account: name for account, name in admin.people} == {
        joined.account_id: "Ada Web",
        met.account_id: "Bo Chat",
    }, "people from the web app and from chat are both named"
    assert sorted(name for _, name in admin.spaces) == ["Data", "Sales"]
    assert [name for _, name in member.spaces] == ["Data"], "a member sees only their Spaces"
