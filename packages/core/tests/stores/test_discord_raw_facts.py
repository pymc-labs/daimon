"""Discord's raw facts per server: a whole set per generation, Discord's single changes on
top, and a snapshot the Spaces resolver decides from as it would from the facts themselves."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from daimon.core import spaces
from daimon.core.channel_visibility import DISCORD_READ_HISTORY, DISCORD_VIEW_CHANNEL
from daimon.core.spaces import Call
from daimon.core.stores import audience_facts
from daimon.core.stores import discord_raw_facts as store
from daimon.core.stores.discord_raw_facts import (
    MEMBER,
    ROLE,
    Channel,
    Member,
    Overwrite,
    RawFacts,
    StoredRawFacts,
)
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession

NOW = datetime(2026, 12, 12, 18, 0, tzinfo=UTC)
GUILD = "700000000000000001"
TEAM = "710000000000000001"
VR = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
GENERAL, SMALL, CATEGORY, THREAD = (
    "720000000000000001",
    "720000000000000002",
    "720000000000000003",
    "720000000000000004",
)
FACTS = RawFacts(
    GUILD,
    "730000000000000009",
    {GUILD: 0, TEAM: VR},
    (
        Channel(CATEGORY, 4, name="Team"),
        Channel(GENERAL, 0, CATEGORY, "general"),
        Channel(
            SMALL,
            0,
            CATEGORY,
            "small",
            (Overwrite(ROLE, TEAM, 0, VR), Overwrite(MEMBER, "730000000000000001", VR, 0)),
        ),
        Channel(THREAD, 11, SMALL),
    ),
    (
        Member("730000000000000001", (GUILD, TEAM)),
        Member("730000000000000002", (TEAM,), timed_out_until=NOW + timedelta(hours=1)),
        Member("730000000000000003", (), is_bot=True),
    ),
)


async def _publish(session: AsyncSession, tenant_id: uuid.UUID, facts: RawFacts = FACTS) -> int:
    generation = await audience_facts.publish_facts(
        session, tenant_id=tenant_id, rooms={}, now=NOW, fresh_until=NOW + timedelta(minutes=3)
    )
    await store.replace_raw_facts(
        session, tenant_id=tenant_id, facts=facts, generation=generation, now=NOW
    )
    return generation


async def _read(session: AsyncSession, tenant_id: uuid.UUID) -> StoredRawFacts:
    found = await store.read_raw_facts(session, tenant_id=tenant_id)
    assert found is not None
    return found


def _sorted(facts: RawFacts) -> RawFacts:
    return RawFacts(
        facts.guild_id,
        facts.owner_id,
        facts.roles,
        tuple(
            Channel(c.id, c.type, c.parent_id, c.name, tuple(sorted(c.overwrites, key=repr)))
            for c in sorted(facts.channels, key=lambda c: c.id)
        ),
        tuple(sorted(facts.members, key=lambda m: m.id)),
    )


async def test_a_whole_set_reads_back_as_written_and_replaces_the_last(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    assert await store.read_raw_facts(db_session, tenant_id=tenant.id) is None, "none written"
    await _publish(db_session, tenant.id, RawFacts(GUILD, "x", {"9": 1}, (Channel("9", 0),)))
    generation = await _publish(db_session, tenant.id)
    found = await _read(db_session, tenant.id)
    assert found.facts == _sorted(FACTS)
    assert found.generation == found.state_generation == generation
    assert found.usable(NOW + timedelta(minutes=1))
    other = await make_tenant(db_session)
    assert await store.read_raw_facts(db_session, tenant_id=other.id) is None, "per server"


async def test_facts_are_usable_only_while_complete_fresh_and_of_the_current_generation(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    await _publish(db_session, tenant.id)
    soon, late = NOW + timedelta(minutes=1), NOW + timedelta(minutes=4)
    assert (await _read(db_session, tenant.id)).usable(soon)
    assert not (await _read(db_session, tenant.id)).usable(late), "past fresh_until"
    assert (await _read(db_session, tenant.id)).snapshot(late)["state"]["complete"] is False
    await audience_facts.publish_facts(
        db_session, tenant_id=tenant.id, rooms={}, now=NOW, fresh_until=late
    )
    assert not (await _read(db_session, tenant.id)).usable(soon), "a newer set, not written here"
    await _publish(db_session, tenant.id)
    await audience_facts.mark_unknown(db_session, tenant_id=tenant.id, now=NOW)
    assert not (await _read(db_session, tenant.id)).usable(soon), "marked unknown"


async def test_single_changes_apply_on_top_of_the_whole_set(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    generation = await _publish(db_session, tenant.id)
    joined = Member("730000000000000004", (TEAM,))
    await store.put_members(
        db_session,
        tenant_id=tenant.id,
        members=[joined, Member("730000000000000002", (GUILD,))],
    )
    assert (
        await store.drop_members(db_session, tenant_id=tenant.id, user_ids=["730000000000000003"])
        == 1
    )
    await store.put_channels(
        db_session,
        tenant_id=tenant.id,
        channels=[Channel(SMALL, 0, None, "renamed", (Overwrite(ROLE, GUILD, 0, VR),))],
    )
    assert await store.drop_channels(db_session, tenant_id=tenant.id, channel_ids=[THREAD]) == 1
    await store.put_roles(db_session, tenant_id=tenant.id, roles={TEAM: 1, "711": 2})
    assert await store.drop_roles(db_session, tenant_id=tenant.id, role_ids=["711"]) == 1
    assert await store.drop_members(db_session, tenant_id=tenant.id, user_ids=[]) == 0
    found = await _read(db_session, tenant.id)
    assert found.generation == generation, "single changes keep the set's generation"
    assert found.facts.roles == {GUILD: 0, TEAM: 1}
    assert found.facts.channels == (
        Channel(GENERAL, 0, CATEGORY, "general"),
        Channel(SMALL, 0, None, "renamed", (Overwrite(ROLE, GUILD, 0, VR),)),
        Channel(CATEGORY, 4, None, "Team"),
    )
    assert [(m.id, m.role_ids) for m in found.facts.members] == [
        ("730000000000000001", (GUILD, TEAM)),
        ("730000000000000002", (GUILD,)),
        ("730000000000000004", (TEAM,)),
    ]
    await store.put_channels(
        db_session,
        tenant_id=tenant.id,
        channels=[Channel(GENERAL, 0, CATEGORY, "general", (Overwrite(ROLE, TEAM, VR, 0),))],
    )
    assert await store.drop_roles(db_session, tenant_id=tenant.id, role_ids=[TEAM]) == 1
    found = await _read(db_session, tenant.id)
    assert all(not c.overwrites or c.id == SMALL for c in found.facts.channels), (
        "a deleted role's overwrites go with it"
    )


def _decided(facts: dict[str, Any], who: str, room: str) -> spaces.Audience:
    policy = spaces.from_yaml_spaces({"team": {"member_roles": [TEAM]}})
    snapshot = {
        **facts,
        "asker": {"account": "an-account"},
        "audience_hold": "off",
        "room_facts": {},
        "policy": policy,
    }
    return spaces.decide(snapshot, Call(("turn", "discord", "channel"), who, room))


async def test_the_stored_snapshot_decides_as_the_facts_it_was_written_from(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    await _publish(db_session, tenant.id)
    at = NOW + timedelta(minutes=1)
    stored = (await _read(db_session, tenant.id)).snapshot(at)
    direct = StoredRawFacts(
        _sorted(FACTS), 1, complete=True, fresh_until=NOW + timedelta(minutes=3), state_generation=1
    ).snapshot(at)
    assert set(stored) == {"now", "state", "guild", "roles", "rooms", "members"}
    for who, room in [
        ("730000000000000001", SMALL),
        ("730000000000000001", THREAD),
        ("730000000000000002", GENERAL),
    ]:
        assert _decided(stored, who, room) == _decided(direct, who, room)
    small = _decided(stored, "730000000000000001", SMALL)
    assert small.readers == ("730000000000000001",), "the overwrite, not the role, lets them in"
    stale = (await _read(db_session, tenant.id)).snapshot(NOW + timedelta(minutes=4))
    assert _decided(stale, "730000000000000001", SMALL).spaces == (), "stale is no Space"
