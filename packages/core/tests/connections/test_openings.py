"""Who opens a connection in a channel people from outside read, where, and what is said of it."""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from daimon.core.audience_facts import RoomFacts
from daimon.core.connections import manage, openings
from daimon.core.connections.model import ADMIN_ONLY, GONE, Actor, Done, Person, Refused
from daimon.core.connections.openings import Openings, set_outside, set_outside_from_web
from daimon.core.stores import connection_openings
from daimon.core.stores import connections as store
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.connection_openings import Channel
from daimon.core.stores.connections import Audience, ConnectionRow, SignIn
from daimon.core.stores.platform_names import (
    ChannelSighting,
    mark_channel_status,
    upsert_channel_names,
)
from daimon.core.stores.security_audit import list_events
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_account, make_tenant

from .conftest import World
from .support import NOW, named_space, rooms_on

HERE = Channel("discord", "100")


@pytest.fixture(autouse=True)
async def _rooms_known(world: World) -> None:
    await rooms_on(world.deps.sessions, world.tenant_id)


async def _docs(world: World, *, sign_in: SignIn = "none") -> ConnectionRow:
    done = await manage.add(
        world.deps, world.member, name="Docs", url="https://docs.example.com/mcp", sign_in=sign_in
    )
    assert isinstance(done, Done) and done.connection is not None, done
    return done.connection


async def _share(world: World, conn: ConnectionRow, audience: Audience) -> None:
    space = (
        await named_space(world.deps.sessions, world.tenant_id, "north")
        if audience == "space"
        else None
    )
    person = world.other_member.person.account_id if audience == "person" else None
    async with world.deps.sessions.begin() as session:
        await store.add_share(
            session, tenant_id=world.tenant_id, connection_id=conn.id, audience=audience,
            person_id=person, space_id=space, requested_by=None,
        )  # fmt: skip


async def _open(world: World, conn: ConnectionRow) -> list[str]:
    async with world.deps.sessions() as session:
        found = await connection_openings.list_channels(
            session, tenant_id=world.tenant_id, connection_id=conn.id
        )
    return [channel.channel_id for channel in found]


async def test_only_an_admin_opens_a_connection_and_only_in_that_channel(world: World) -> None:
    conn = await _docs(world)
    for connection_id in (conn.id, uuid.uuid4()):
        refused = await set_outside(
            world.deps, world.member, connection_id, channel=HERE, outside=True
        )
        assert refused == Refused(ADMIN_ONLY), "who added it may not, nor learn that one is gone"
    assert await _open(world, conn) == []

    done = await set_outside(world.deps, world.admin, conn.id, channel=HERE, outside=True)
    assert isinstance(done, Done) and await _open(world, conn) == ["100"], "also with no share"
    gone = await set_outside(world.deps, world.admin, uuid.uuid4(), channel=HERE, outside=True)
    assert gone == Refused(GONE)
    done = await set_outside(world.deps, world.other_admin, conn.id, channel=HERE, outside=False)
    assert isinstance(done, Done) and await _open(world, conn) == []

    async with world.deps.sessions() as session:
        events = await list_events(session, tenant_id=world.tenant_id)
    assert sorted((e.outcome, e.reason, e.target_channel_id) for e in events) == [
        ("allowed", "off", "100"), ("allowed", "on", "100"),
        ("denied", "not_admin", "100"), ("denied", "not_admin", "100"),
    ], "each try is in the audit, with its channel"  # fmt: skip


async def test_what_only_a_space_has_is_never_opened(world: World) -> None:
    conn = await _docs(world)
    await _share(world, conn, "space")
    refused = await set_outside(world.deps, world.admin, conn.id, channel=HERE, outside=True)
    assert refused == Refused(openings.NOT_FOR_OUTSIDE) and await _open(world, conn) == []
    closed = await set_outside(world.deps, world.admin, conn.id, channel=HERE, outside=False)
    assert isinstance(closed, Done), "closing it is always possible"
    await _share(world, conn, "everyone")
    done = await set_outside(world.deps, world.admin, conn.id, channel=HERE, outside=True)
    assert isinstance(done, Done), "everyone's share is the wider one"


@pytest.mark.parametrize(
    ("audience", "sign_in", "who"),
    [
        (None, "none", "Only the people who have it can use it there."),
        ("person", "none", "Only the people who have it can use it there."),
        ("everyone", "none", "People from outside can use it too."),
        ("everyone", "person", "People from outside can't use it themselves."),
    ],
)
async def test_the_answer_says_where_and_who_can_use_it_and_not_who_has_it(
    world: World, audience: Audience | None, sign_in: SignIn, who: str
) -> None:
    conn = await _docs(world, sign_in=sign_in)
    if audience is not None:
        await _share(world, conn, audience)
    said = "in this channel and its threads while people from outside read there."
    for outside, text in ((True, f"It works {said} {who}"), (False, f"It does not work {said}")):
        done = await set_outside(world.deps, world.admin, conn.id, channel=HERE, outside=outside)
        assert isinstance(done, Done) and done.text == f"Docs: {text}"


async def test_the_web_app_offers_the_channels_people_from_outside_read(world: World) -> None:
    conn = await _docs(world)
    async with world.deps.sessions.begin() as session:
        tenant = await get_tenant(session, world.tenant_id)
        assert tenant is not None
        ids = {"tenant_id": tenant.id, "platform": tenant.platform}
        await upsert_channel_names(
            session,
            names={"100": ChannelSighting("acme"), "200": ChannelSighting("team")},
            **ids,
        )
        read = {"100": True, "200": False, "300": True}
        await publish_facts(
            session, tenant_id=tenant.id, now=NOW, fresh_until=NOW + timedelta(minutes=3),
            rooms={ch: StoredRoom(RoomFacts(contained=out, narrow=False)) for ch, out in read.items()},
        )  # fmt: skip
    found = await openings.openings(world.deps.sessions, conn)
    assert found == Openings({}, {"100": "acme"}), "neither the team's own nor one with no name"

    async def change(channel_id: str, outside: bool) -> object:
        return await set_outside_from_web(
            world.deps, world.admin, conn.id, channel_id=channel_id, outside=outside
        )

    assert await change("200", True) == Refused(openings.NOT_KNOWN)
    done = await change("100", True)
    assert isinstance(done, Done) and "in #acme and its threads" in done.text
    by_member = await set_outside_from_web(
        world.deps, world.member, conn.id, channel_id="200", outside=True
    )
    assert by_member == Refused(ADMIN_ONLY), "and is not told who reads which channel"

    async with world.deps.sessions.begin() as session:
        await mark_channel_status(session, statuses={"100": "gone"}, **ids)
    found = await openings.openings(world.deps.sessions, conn)
    assert (set(found.open_in), found.choices) == ({"100"}, {}), "it is gone and still listed"
    assert isinstance(await change("100", False), Done) and await _open(world, conn) == []


async def test_discord_opens_nothing_until_rooms_with_outside_people_is_on(world: World) -> None:
    """Discord says which channels people from outside read only with that setting on. Closing
    waits for it too; Slack and Teams need nothing."""
    conn = await _docs(world)
    on = await set_outside(world.deps, world.admin, conn.id, channel=HERE, outside=True)
    assert isinstance(on, Done)
    for value in ("off", "shadow"):
        await rooms_on(world.deps.sessions, world.tenant_id, value)
        for outside in (True, False):
            by_admin = await set_outside(
                world.deps, world.admin, conn.id, channel=HERE, outside=outside
            )
            assert by_admin == Refused(openings.NEEDS_ROOMS_SETTING), (value, outside)
        by_web = await set_outside_from_web(
            world.deps, world.admin, conn.id, channel_id="100", outside=False
        )
        assert by_web == Refused(openings.NEEDS_ROOMS_SETTING)
        assert await _open(world, conn) == ["100"], "nothing changed"

    async with world.deps.sessions.begin() as session:
        slack = await make_tenant(session, platform="slack")
        asker = Actor(
            Person(slack.id, (await make_account(session, tenant=slack)).id, "slack", "U1"),
            admin=True,
        )
        there = await store.create_connection(
            session, tenant_id=slack.id, key="docs", name="Docs",
            url="https://docs.example.com/mcp", sign_in="none", signed_server=None, added_by=None,
        )  # fmt: skip
    where = Channel("slack", "C1")
    done = await set_outside(world.deps, asker, there.id, channel=where, outside=True)
    assert isinstance(done, Done), "the setting is Discord's"


async def test_only_an_admin_shares_with_everyone_what_is_open_in_a_channel(world: World) -> None:
    """Everyone's share makes it work for people from outside where it is open."""
    conn = await _docs(world)
    for who in (world.member, world.admin):
        done = await manage.share(world.deps, who, conn.id, audience="person",
                                  person_id=world.other_member.person.account_id)  # fmt: skip
        assert isinstance(done, Done), "a person is shared with as before"
    await set_outside(world.deps, world.admin, conn.id, channel=HERE, outside=True)
    refused = await manage.share(world.deps, world.member, conn.id, audience="everyone")
    assert refused == Refused(manage.ONLY_ADMIN_WIDENS) and "Ask an admin" in refused.text
    done = await manage.share(world.deps, world.admin, conn.id, audience="everyone")
    assert isinstance(done, Done)

    other = await _docs(world)
    done = await manage.share(world.deps, world.member, other.id, audience="everyone")
    assert isinstance(done, Done), "what is open nowhere is shared as before"
