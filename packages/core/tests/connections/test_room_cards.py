"""Which approval cards a room gets, decided by who reads it and not by how the turn is held."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core.audience_facts import RoomFacts
from daimon.core.call_place import CallPlace
from daimon.core.config import McpIdentitySettings
from daimon.core.confirmation import ConnectionCard
from daimon.core.connections import manage, manage_card, openings
from daimon.core.connections.agent_use import AgentTurn, usable_in_room
from daimon.core.connections.model import Done, Refused
from daimon.core.connections.openings import set_outside
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.connection_openings import Channel
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.tool_safety import ToolCall
from daimon.testing.shared_helpers import settings as make_settings

from .conftest import World
from .support import NOW, rooms_on

CHANNEL = "100"
HERE = Channel("discord", CHANNEL)


async def _ask(world: World, tool: str, held: str | None, *, dm: bool = False, **sent: object):
    person = world.admin.person
    place = CallPlace(
        world.tenant_id, "turn", "discord", "dm" if dm else "channel", person.account_id,
        person.platform_user_id, None if dm else CHANNEL, attended=True, held=held,
    )  # fmt: skip
    turn = AgentTurn(place, "agent_x", person, present=True, asked=True)
    call = ToolCall(tool_use_id="t", server_name="daimon", tool_name=tool, input=sent)
    return await manage_card.manage_card(
        world.deps.sessions, McpIdentitySettings(), None, world.admin, call, turn=turn
    )


@pytest.mark.parametrize("held", [None, CHANNEL])
@pytest.mark.parametrize("read", ["outsiders", "nobody can say"])
async def test_where_people_from_outside_read_only_opening_and_closing_has_a_card(
    world: World, held: str | None, read: str
) -> None:
    """Teams and Slack turns are not held, and are the same room as a held Discord one."""
    done = await manage.add(
        world.deps, world.member, name="Docs", url="https://docs.example.com/mcp", sign_in="none"
    )
    assert isinstance(done, Done)
    await rooms_on(world.deps.sessions, world.tenant_id)
    if read == "outsiders":
        async with world.deps.sessions.begin() as session:
            await publish_facts(
                session, tenant_id=world.tenant_id, now=NOW,
                fresh_until=NOW + timedelta(minutes=3),
                rooms={CHANNEL: StoredRoom(RoomFacts(contained=True, narrow=False))},
            )  # fmt: skip
    for tool, sent in (
        ("remove_connection", {"connection": "Docs"}),
        ("share_connection", {"connection": "Docs", "everyone": True}),
        ("change_connection", {"connection": "Docs", "paused": True}),
    ):
        assert await _ask(world, tool, held, **sent) == Refused(openings.ONLY_THIS_HERE), tool
    card = await _ask(world, "change_connection", held, connection="Docs", outside=True)
    assert isinstance(card, ConnectionCard), "opening is what a room like that may ask"

    for tool, sent in (
        ("remove_connection", {"connection": "Docs"}),
        ("share_connection", {"connection": "Docs", "everyone": True}),
    ):
        assert isinstance(await _ask(world, tool, None, dm=True, **sent), ConnectionCard), tool


async def test_a_refusal_names_only_what_is_usable_where_people_from_outside_read(
    world: World,
) -> None:
    """A watch or a request that names a connection hears of those usable in the room only."""
    docs, other = [
        (
            await manage.add(
                world.deps, world.member, name=name, url=f"https://{name}.example.com/mcp",
                sign_in="none",
            )
        ).connection  # type: ignore[union-attr]
        for name in ("docs", "wiki")
    ]  # fmt: skip
    assert docs is not None and other is not None
    for conn in (docs, other):
        done = await manage.share(world.deps, world.admin, conn.id, audience="everyone")
        assert isinstance(done, Done)
        let = await manage.set_preapproved(world.deps, world.admin, conn.id, preapproved=True)
        assert isinstance(let, Done), "nobody is asked first"
    await rooms_on(world.deps.sessions, world.tenant_id)
    async with world.deps.sessions.begin() as session:
        await set_feature_value(
            session, target=FeatureTarget("workspace"), key="connections", value="on",
            set_by=None, surface="cli", tenant_id=world.tenant_id,
        )  # fmt: skip
        await publish_facts(
            session, tenant_id=world.tenant_id, now=NOW, fresh_until=NOW + timedelta(minutes=3),
            rooms={CHANNEL: StoredRoom(RoomFacts(contained=True, narrow=False))},
        )  # fmt: skip
    person = world.other_member.person

    async def named(*, dm: bool = False) -> frozenset[uuid.UUID] | None:
        place = CallPlace(
            world.tenant_id, "turn", "discord", "dm" if dm else "channel", person.account_id,
            person.platform_user_id, None if dm else CHANNEL, attended=True,
        )  # fmt: skip
        turn = AgentTurn(place, "agent_x", person, present=True, asked=True)
        return await usable_in_room(
            world.deps.sessions, make_settings(), turn, now=datetime.now(UTC)
        )

    assert await named() == frozenset(), "nothing is open there yet, so nothing is named"
    done = await set_outside(world.deps, world.admin, docs.id, channel=HERE, outside=True)
    assert isinstance(done, Done)
    assert await named() == {docs.id}, "only the one opened there"
    assert await named(dm=True) is None, "a private chat hides nothing"
