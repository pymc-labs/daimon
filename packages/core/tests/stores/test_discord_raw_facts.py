"""Discord's raw facts per server: a whole set per generation, Discord's single changes on
top, one consistent read, and a snapshot the Spaces resolver decides from as it would from
the facts themselves. The read opens its own transaction, so these tests commit."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import pytest_asyncio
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
from daimon.core.stores.tenants import delete_tenant
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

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


Sessions = async_sessionmaker[AsyncSession]


@pytest_asyncio.fixture
async def sessions(db_committing_engine: AsyncEngine) -> Sessions:
    return async_sessionmaker(db_committing_engine, expire_on_commit=False)


@pytest_asyncio.fixture
async def tenant(sessions: Sessions) -> AsyncIterator[uuid.UUID]:
    async with sessions.begin() as s:
        tenant_id = (await make_tenant(s)).id
    yield tenant_id
    async with sessions.begin() as s:
        await delete_tenant(s, tenant_id=tenant_id, doors=())


async def _publish(sessions: Sessions, tenant_id: uuid.UUID, facts: RawFacts = FACTS) -> int:
    async with sessions.begin() as s:
        generation = await audience_facts.publish_facts(
            s, tenant_id=tenant_id, rooms={}, now=NOW, fresh_until=NOW + timedelta(minutes=3)
        )
        await store.replace_raw_facts(
            s, tenant_id=tenant_id, facts=facts, generation=generation, now=NOW
        )
    return generation


async def _read(sessions: Sessions, tenant_id: uuid.UUID) -> StoredRawFacts:
    found = await store.read_raw_facts(sessions, tenant_id=tenant_id)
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
    sessions: Sessions, tenant: uuid.UUID
) -> None:
    assert await store.read_raw_facts(sessions, tenant_id=tenant) is None, "none written"
    await _publish(sessions, tenant, RawFacts(GUILD, "x", {"9": 1}, (Channel("9", 0),)))
    generation = await _publish(sessions, tenant)
    found = await _read(sessions, tenant)
    assert found.facts == _sorted(FACTS)
    assert found.generation == found.state_generation == generation
    assert found.usable(NOW + timedelta(minutes=1))
    assert await store.read_raw_facts(sessions, tenant_id=uuid.uuid4()) is None, "per server"


async def test_facts_are_usable_only_while_complete_fresh_and_of_the_current_generation(
    sessions: Sessions, tenant: uuid.UUID
) -> None:
    await _publish(sessions, tenant)
    soon, late = NOW + timedelta(minutes=1), NOW + timedelta(minutes=4)
    found = await _read(sessions, tenant)
    assert found.usable(soon)
    assert not found.usable(late), "past fresh_until"
    assert found.snapshot(late)["state"]["complete"] is False
    async with sessions.begin() as s:
        await audience_facts.publish_facts(s, tenant_id=tenant, rooms={}, now=NOW, fresh_until=late)
    assert not (await _read(sessions, tenant)).usable(soon), "a newer set, not written here"
    await _publish(sessions, tenant)
    async with sessions.begin() as s:
        await audience_facts.mark_unknown(s, tenant_id=tenant, now=NOW)
    assert not (await _read(sessions, tenant)).usable(soon), "marked unknown"


async def test_a_set_marked_stale_stays_stale_until_the_next_whole_set(
    sessions: Sessions, tenant: uuid.UUID
) -> None:
    """A writer that lost a single change: renewing the state does not bring trust back,
    and a mark meant for an older set leaves a newer one alone."""
    soon = NOW + timedelta(minutes=1)
    old = await _publish(sessions, tenant)
    new = await _publish(sessions, tenant)
    async with sessions.begin() as s:
        assert not await store.stale_raw_facts(s, tenant_id=tenant, generation=old)
    assert (await _read(sessions, tenant)).usable(soon), "a newer set is not marked"
    async with sessions.begin() as s:
        assert await store.stale_raw_facts(s, tenant_id=tenant, generation=new)
        assert await audience_facts.renew_fresh_until(
            s, tenant_id=tenant, generation=new, fresh_until=NOW + timedelta(minutes=3), now=NOW
        )
    stale = await _read(sessions, tenant)
    assert stale.facts == _sorted(FACTS), "kept, only distrusted"
    assert not stale.usable(soon), "renewal does not restore trust"
    await _publish(sessions, tenant)
    assert (await _read(sessions, tenant)).usable(soon), "a whole set does"


async def test_single_changes_apply_on_top_of_the_whole_set(
    sessions: Sessions, tenant: uuid.UUID
) -> None:
    generation = await _publish(sessions, tenant)
    async with sessions.begin() as s:
        await store.put_members(
            s,
            tenant_id=tenant,
            members=[Member("730000000000000004", (TEAM,)), Member("730000000000000002", (GUILD,))],
        )
        assert await store.drop_members(s, tenant_id=tenant, user_ids=["730000000000000003"]) == 1
        await store.put_channels(
            s,
            tenant_id=tenant,
            channels=[Channel(SMALL, 0, None, "renamed", (Overwrite(ROLE, GUILD, 0, VR),))],
        )
        assert await store.drop_channels(s, tenant_id=tenant, channel_ids=[THREAD]) == 1
        await store.put_roles(s, tenant_id=tenant, roles={TEAM: 1, "711": 2})
        assert await store.drop_roles(s, tenant_id=tenant, role_ids=["711"]) == 1
        assert await store.drop_members(s, tenant_id=tenant, user_ids=[]) == 0
    found = await _read(sessions, tenant)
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
    async with sessions.begin() as s:
        await store.put_channels(
            s,
            tenant_id=tenant,
            channels=[Channel(GENERAL, 0, CATEGORY, "general", (Overwrite(ROLE, TEAM, VR, 0),))],
        )
        assert await store.drop_roles(s, tenant_id=tenant, role_ids=[TEAM]) == 1
    found = await _read(sessions, tenant)
    assert all(not c.overwrites or c.id == SMALL for c in found.facts.channels), (
        "a deleted role's overwrites go with it"
    )
    assert [(m.id, m.role_ids) for m in found.facts.members] == [
        ("730000000000000001", (GUILD,)),
        ("730000000000000002", (GUILD,)),
        ("730000000000000004", ()),
    ], "and its members hold it no more"
    snapshot = found.snapshot(NOW + timedelta(minutes=1))
    only_team = next(m for m in snapshot["members"] if m["id"] == "730000000000000004")
    assert only_team["roles"] == [], "a member who held only the deleted role holds none"


async def test_a_read_sees_one_moment_while_a_change_commits_between_its_queries(
    sessions: Sessions, tenant: uuid.UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _publish(sessions, tenant)
    members = store._members  # pyright: ignore[reportPrivateUsage]

    async def a_change_lands_first(session: AsyncSession, tenant_id: uuid.UUID) -> Any:
        # Another connection drops a role and its holders' grip on it, and commits, after
        # this read has already read the roles.
        async with sessions.begin() as other:
            await store.drop_roles(other, tenant_id=tenant_id, role_ids=[TEAM])
        return await members(session, tenant_id)

    monkeypatch.setattr(store, "_members", a_change_lands_first)
    found = await _read(sessions, tenant)
    assert found.facts == _sorted(FACTS), "the roles and the members are of one moment"
    monkeypatch.undo()
    after = await _read(sessions, tenant)
    assert TEAM not in after.facts.roles
    assert all(TEAM not in m.role_ids for m in after.facts.members)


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
    sessions: Sessions, tenant: uuid.UUID
) -> None:
    await _publish(sessions, tenant)
    at = NOW + timedelta(minutes=1)
    found = await _read(sessions, tenant)
    stored = found.snapshot(at)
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
    stale = found.snapshot(NOW + timedelta(minutes=4))
    assert _decided(stale, "730000000000000001", SMALL).spaces == (), "stale is no Space"
