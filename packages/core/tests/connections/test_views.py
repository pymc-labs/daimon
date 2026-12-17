"""What a list and one connection's screen show each reader: who sees which connection, who
sees its shares, every tool and the agents that hold it, and what the server is asked."""

from __future__ import annotations

import uuid

import pytest
from daimon.core.connections.model import Actor
from daimon.core.connections.views import detail, listing
from daimon.core.stores import connection_requests as requests
from daimon.core.stores import connections as store
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_calls import NOW, SKILL_URI, Scene, Server


@pytest.fixture
def scene(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> Scene:
    return Scene(committing_sessionmaker, Server())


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
