"""`decide_operation`, the one Spaces decision for one operation: four states.

Off and Report only cost one read of the switch, whose statements the database limits, and
decide nothing. On, every fact is read in one read-only REPEATABLE READ transaction of the
decision's own, so a caller's factory bound to its open connection keeps its transaction as
it was. A failed read is
`Unreadable` and never Off; a place not known for now is `Unplaced` and never a refusal
that stays. A decision is an ordinary frozen value. `daimon.core.spaces` itself is tested
on its own, and where each caller's place comes from in `test_call_place.py`.
"""

from __future__ import annotations

import asyncio
import dataclasses
import pickle
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from contextlib import contextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any, cast

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import pytest
import pytest_asyncio
from daimon.core import place_decision, spaces
from daimon.core._models import (
    AgentToolRuleRecord,
    FeatureValue,
    Space,
    Tenant,
    TenantAccessPolicyRecord,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.call_place import CallPlace, of_personal
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_NAME, MA_METADATA_KEY_TENANT
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import create_owned_agent
from daimon.core.place_decision import (
    ROOM_READERS_UNKNOWN,
    Complete,
    Incomplete,
    Off,
    Operation,
    Placed,
    Restriction,
    Unknown,
    Unplaced,
    Unreadable,
    calculate_place_in,
    decide_operation,
    room_space_binding,
    rule_for,
)
from daimon.core.scope import ChannelScopeRef
from daimon.core.space_access import NoRoom, Place, Spaces, Standing, resolve_place
from daimon.core.spaces import WORKSPACE, from_yaml_spaces
from daimon.core.stores import audience_facts
from daimon.core.stores import discord_raw_facts as raw_facts
from daimon.core.stores.access_policy import load_access_policy, policy_revision, set_access_policy
from daimon.core.stores.accounts import get_account
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.spaces import (
    mark_prepared,
    named_space_id,
    put_named_spaces,
    room_set_id,
    workspace_space_id,
)
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import DAIMON_SERVER_NAME, RENAMED_DAIMON_TOOLS, ToolSafetyPolicy
from daimon.testing.db import DatabasePreflight, build_test_engine, statements
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from sqlalchemy import event, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
)
from sqlalchemy.pool import NullPool
from structlog.testing import capture_logs

from .stores.test_discord_raw_facts import FACTS, GENERAL, SMALL, TEAM, THREAD

NOW = datetime(2026, 12, 12, 18, 0, tzinfo=UTC)
ASKER = "730000000000000001"
OUTSIDER = "730000000000000009"
TOOLS = "https://tools.example.com/mcp"
AGENT = "agent_a"
OPERATION = Operation(AGENT, "tools", TOOLS, "delete")
#: The switch statements' limit in the tests that reach it: short, so none waits long.
LIMIT_MS = 45
PINNED_ROOM = "720000000000000099"

Sessions = async_sessionmaker[AsyncSession]


def _clock(at: datetime = NOW) -> Any:
    return lambda: at


async def _decide(
    sessions: Sessions, caller: CallPlace, operation: Operation = OPERATION, *, at: datetime = NOW
) -> place_decision.PlaceDecision:
    return await decide_operation(sessions, caller, operation, clock=_clock(at))


async def _switch(
    session: AsyncSession, tenant_id: uuid.UUID, value: str, key: str = "spaces"
) -> None:
    session.add(
        FeatureValue(tenant_id=tenant_id, tier="workspace", key=key, value=value, surface="cli")
    )
    await session.flush()


async def _facts(session: AsyncSession, tenant_id: uuid.UUID, at: datetime = NOW) -> int:
    """Discord facts for the workspace (`FACTS`), fresh for three minutes; their generation."""
    generation = await audience_facts.publish_facts(
        session, tenant_id=tenant_id, rooms={}, now=at, fresh_until=at + timedelta(minutes=3)
    )
    await raw_facts.replace_raw_facts(
        session, tenant_id=tenant_id, facts=FACTS, generation=generation, now=at
    )
    return generation


def _turn(
    tenant_id: uuid.UUID,
    account: uuid.UUID | None,
    kind: str = "channel",
    *,
    room: str | None = GENERAL,
    held: str | None = None,
    asker: str | None = ASKER,
) -> CallPlace:
    """A chat turn's place as the relay verified it (`call_place.of_turn`)."""
    platform = "web" if kind == "web" else "discord"
    own = kind in ("dm", "web")
    return CallPlace(
        tenant_id, "turn", platform, kind, account, None if platform == "web" else asker,
        None if own else room, held=held, attended=True,
    )  # fmt: skip


def _rule(
    tenant_id: uuid.UUID,
    space: uuid.UUID | None,
    tool: str,
    value: str | None,
    *,
    room: str | None = None,
    url: str = TOOLS,
    agent: str = AGENT,
) -> AgentToolRuleRecord:
    """A tool rule of `space`; with no Space, `agent`'s own one that no Space holds yet."""
    return AgentToolRuleRecord(
        tenant_id=tenant_id, agent_id=agent if space is None else str(space),
        agent_name="researcher", space_id=space, channel_id=room, tool_key=tool, server_url=url,
        rule=value, scope="chat", revision=1, set_by="admin", set_at=NOW,
    )  # fmt: skip


def _rules(found: Placed | Unplaced) -> set[tuple[str, str]]:
    return {(r.tool_key, r.rule) for r in found.restrictions}


async def _name_spaces(
    session: AsyncSession, tenant_id: uuid.UUID, *, servers: tuple[str, ...] = ()
) -> None:
    """Spaces `north` (the team role, pinned to `GENERAL`) and `south` (another role)."""
    part = from_yaml_spaces(
        {
            "north": {
                "member_roles": ["710000000000000001"],
                "rooms": [GENERAL],
                "mcp_servers": {server: {} for server in servers},
            },
            "south": {"member_roles": ["710000000000000002"]},
        }
    )
    await set_access_policy(
        session, tenant_id=tenant_id, policy=TenantAccessPolicy.model_validate(part)
    )
    rooms = {n: tuple(cast("dict[str, Any]", sp)["rooms"]) for n, sp in part["spaces"].items()}
    await put_named_spaces(session, tenant_id=tenant_id, rooms=rooms)


@dataclasses.dataclass(frozen=True)
class World:
    tenant_id: uuid.UUID
    account: uuid.UUID
    workspace: uuid.UUID

    @property
    def turn(self) -> CallPlace:
        return _turn(self.tenant_id, self.account)


@pytest_asyncio.fixture
async def world(committing_sessionmaker: Sessions) -> AsyncIterator[World]:
    """A Discord workspace with its own Space, fresh facts and a person; Spaces unset."""
    async with committing_sessionmaker.begin() as s:
        tenant = await make_tenant(s)
        account = (await make_account(s, tenant=tenant)).id
        ws = workspace_space_id(tenant.id)
        s.add(Space(id=ws, tenant_id=tenant.id, kind="workspace", label="workspace"))
        await _facts(s, tenant.id)
    yield World(tenant.id, account, ws)


async def _on(sessions: Sessions, world: World, *rules: AgentToolRuleRecord) -> None:
    async with sessions.begin() as s:
        await _switch(s, world.tenant_id, "on")
        s.add_all(rules)


OTHER_ROLE = "710000000000000002"
#: How the policy may name Spaces for `GENERAL`, `SMALL` and its thread: the authored Spaces,
#: other policy parts, and the pins the stored rows hold when they differ from the policy's.
SPACE_LAYOUTS: dict[str, tuple[dict[str, Any], dict[str, Any], dict[str, tuple[str, ...]]]] = {
    "none": ({}, {}, {}),
    "pinned": ({"north": {"member_roles": [TEAM], "rooms": [GENERAL, SMALL]}}, {}, {}),
    "a reader outside": ({"north": {"member_roles": [OTHER_ROLE], "rooms": [GENERAL]}}, {}, {}),
    "a guest reads": (
        {"north": {"member_roles": [OTHER_ROLE], "guest_roles": [TEAM], "rooms": [GENERAL]}},
        {},
        {},
    ),
    "pinned elsewhere in the rows": (
        {
            "north": {"member_roles": [TEAM], "rooms": [GENERAL]},
            "south": {"member_roles": [TEAM], "rooms": [SMALL]},
        },
        {},
        {"north": (SMALL,), "south": (GENERAL,)},
    ),
    "unpinned": ({"north": {"member_roles": [TEAM]}}, {}, {}),
    "unpinned beside a pin": (
        {
            "north": {"member_roles": [TEAM], "rooms": [SMALL]},
            "south": {"member_roles": [TEAM]},
        },
        {},
        {},
    ),
    "ambiguous": (
        {"north": {"member_roles": [TEAM]}, "south": {"member_roles": [TEAM]}},
        {},
        {},
    ),
    "ambiguous through a guest role": (
        {
            "north": {"member_roles": [TEAM]},
            "south": {"member_roles": [OTHER_ROLE], "guest_roles": [TEAM]},
        },
        {},
        {},
    ),
    "no internal reader": (
        {"north": {"member_roles": [TEAM]}},
        {"internal_role_ids": [OTHER_ROLE]},
        {},
    ),
    "kept apart": (
        {"north": {"member_roles": [TEAM]}},
        {"channel_rules": {GENERAL: {"readers": "own", "writers": "own"}}},
        {},
    ),
}


@pytest.mark.parametrize("hold", ["off", "on"])
@pytest.mark.parametrize("layout", SPACE_LAYOUTS)
async def test_the_room_s_space_is_the_one_the_place_decision_finds(
    world: World, committing_sessionmaker: Sessions, layout: str, hold: str
) -> None:
    """For a person every Space admits, a fitting place opens the room's Space, a place that
    does not fit has none, and a place not known has an unknown one."""
    authored, parts, stored = SPACE_LAYOUTS[layout]
    policy = from_yaml_spaces(authored)
    pins = {n: tuple(cast("dict[str, Any]", sp)["rooms"]) for n, sp in policy["spaces"].items()}
    facts = dataclasses.replace(
        FACTS,
        members=(raw_facts.Member(ASKER, (TEAM, OTHER_ROLE)), *FACTS.members[1:]),
    )
    rooms = {
        GENERAL: audience_facts.StoredRoom(RoomFacts(contained=False, narrow=False)),
        SMALL: audience_facts.StoredRoom(RoomFacts(contained=False, narrow=True)),
        THREAD: audience_facts.StoredRoom(
            RoomFacts(contained=False, narrow=True), SMALL, public_thread=True
        ),
    }
    async with committing_sessionmaker.begin() as s:
        await _switch(s, world.tenant_id, "on")
        await _switch(s, world.tenant_id, hold, "audience_hold")
        await set_access_policy(
            s,
            tenant_id=world.tenant_id,
            policy=TenantAccessPolicy.model_validate(
                {**policy, "internal_role_ids": [TEAM], **parts}
            ),
        )
        await put_named_spaces(s, tenant_id=world.tenant_id, rooms=stored or pins)
        generation = await audience_facts.publish_facts(
            s, tenant_id=world.tenant_id, rooms=rooms, now=NOW, fresh_until=NOW + timedelta(1)
        )
        await raw_facts.replace_raw_facts(
            s, tenant_id=world.tenant_id, facts=facts, generation=generation, now=NOW
        )

    room = world.turn
    calls = {
        "general": room,
        "small": dataclasses.replace(room, room_id=SMALL),
        "thread": dataclasses.replace(room, room_id=SMALL, thread_id=THREAD, public_thread=True),
        "unlisted public thread": dataclasses.replace(room, thread_id="9", public_thread=True),
        "unlisted private thread": dataclasses.replace(room, thread_id="9"),
        "unknown room": dataclasses.replace(room, room_id="9"),
        "unknown caller": CallPlace.unknown(world.tenant_id, "discord"),
    }
    seen: set[str | None] = set()
    for name, call in calls.items():
        for at in (NOW, NOW + timedelta(2)):
            found = await _decide(committing_sessionmaker, call, at=at)
            if isinstance(found, Placed):
                expected = found.spaces[0].name if found.fits else ""
            else:
                assert isinstance(found, Unplaced), found
                expected = None
            label = await room_space_binding(committing_sessionmaker, call, clock=_clock(at))
            assert label == expected, (name, at, found.reason)
            seen.add(label)
    assert None in seen and len(seen) > 1, "both a known and an unknown room were compared"


async def test_the_room_s_space_is_read_without_the_whole_place_decision(
    world: World, committing_sessionmaker: Sessions
) -> None:
    """It runs before each post and edit: no tool rules, room audiences or linked accounts."""
    await _on(committing_sessionmaker, world)
    async with committing_sessionmaker.begin() as s:
        await _name_spaces(s, world.tenant_id)
    engine = cast("AsyncEngine", committing_sessionmaker.kw["bind"])
    with statements(engine) as seen:
        await room_space_binding(committing_sessionmaker, world.turn, clock=_clock())
    for table in ("agent_tool_rule", "discord_channel_audience", "platform_principals"):
        assert not any(table in sql for sql in seen), table


# ---- Off and Report only ----------------------------------------------------------------------


@pytest.mark.parametrize("value", [None, "off", "shadow"])
@pytest.mark.parametrize("bound", ["pool", "open transaction"])
async def test_off_and_report_only_read_the_switch_alone(
    world: World,
    committing_sessionmaker: Sessions,
    db_session: AsyncSession,
    db_session_factory: Sessions,
    value: str | None,
    bound: str,
) -> None:
    """The statement limit and the two reads of the switch (the workspace, its value), on a
    connection of the decision's own when the factory's is in the caller's transaction;
    nothing else."""
    if value is not None:
        async with committing_sessionmaker.begin() as s:
            await _switch(s, world.tenant_id, value)
    sessions = committing_sessionmaker
    if bound == "open transaction":
        sessions = db_session_factory
        await db_session.execute(text("SELECT 1"))
    engine = cast("AsyncEngine", committing_sessionmaker.kw["bind"])
    with statements(engine) as seen:
        found = await _decide(sessions, world.turn)
    assert found == Off(world.turn, OPERATION), found
    assert await room_space_binding(sessions, world.turn, clock=_clock()) is None
    limit = f"SET LOCAL statement_timeout = {place_decision.SWITCH_STATEMENT_TIMEOUT_MS}"
    assert len(seen) == 3 and seen[0] == limit, seen


# ---- On: placed, in the decision's own snapshot -----------------------------------------------


@pytest.fixture
def snapshot_seen(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """The isolation and read-only state of the transaction the raw facts are read in."""
    seen: list[tuple[str, str]] = []
    read = place_decision.raw_facts_in

    async def spy(session: AsyncSession, tenant_id: uuid.UUID) -> Any:
        isolation = await session.scalar(text("SHOW transaction_isolation"))
        read_only = await session.scalar(text("SHOW transaction_read_only"))
        seen.append((str(isolation), str(read_only)))
        return await read(session, tenant_id)

    monkeypatch.setattr(place_decision, "raw_facts_in", spy)
    return seen


async def test_a_room_turn_is_placed_with_every_field_read_in_one_snapshot(
    world: World, committing_sessionmaker: Sessions, snapshot_seen: list[tuple[str, str]]
) -> None:
    await _on(
        committing_sessionmaker,
        world,
        _rule(world.tenant_id, world.workspace, "tools/delete", "deny"),
    )
    async with committing_sessionmaker() as s:
        rev = await policy_revision(s, tenant_id=world.tenant_id)

    engine = cast("AsyncEngine", committing_sessionmaker.kw["bind"])
    with statements(engine) as baseline_sql:
        found = await _decide(committing_sessionmaker, world.turn)

    evidence_tables = (
        "discord_signed_evidence",
        "discord_gateway_lease",
        "pg_locks",
        "workspace_members",
        "workspace_member_syncs",
    )
    assert not any(table in sql for sql in baseline_sql for table in evidence_tables)

    async with committing_sessionmaker.begin() as writer:
        await writer.execute(
            text("""
            INSERT INTO discord_signed_evidence
                (tenant_id, certification, generation, holder_owner_key, bot_user_id,
                 contents_sha256, scan_facts, scan_started_at, confirmed_at)
            VALUES (:tenant, 1, 1, 2, '3', :digest, '{"10": 20}', :now, :now)
            """),
            {"tenant": world.tenant_id, "digest": bytes(32), "now": NOW},
        )
    with statements(engine) as malformed_sql:
        assert await _decide(committing_sessionmaker, world.turn) == found
    async with committing_sessionmaker.begin() as writer:
        await writer.execute(
            text("""
            UPDATE discord_signed_evidence
            SET scan_facts = '{}', scan_started_at = :prior, confirmed_at = :prior
            WHERE tenant_id = :tenant
            """),
            {"tenant": world.tenant_id, "prior": NOW - timedelta(minutes=10)},
        )
    with statements(engine) as expired_sql:
        assert await _decide(committing_sessionmaker, world.turn) == found
    async with committing_sessionmaker.begin() as writer:
        await writer.execute(
            text("""
            UPDATE discord_signed_evidence
            SET scan_facts = CAST(:facts AS jsonb),
                scan_started_at = :now, confirmed_at = :now
            WHERE tenant_id = :tenant
            """),
            {
                "tenant": world.tenant_id,
                "now": NOW,
                "facts": '{"v":3,"categories":{"10":"20"},"preview_features":["DISCOVERABLE"]}',
            },
        )
    with statements(engine) as restricted_sql:
        assert await _decide(committing_sessionmaker, world.turn) == found
    assert malformed_sql == expired_sql == restricted_sql == baseline_sql

    assert snapshot_seen == [("repeatable read", "on")] * 4
    assert isinstance(found, Placed), found
    assert (found.classification, found.room_claim) == ("space", "team")
    assert [s.name for s in found.spaces] == [WORKSPACE]
    assert found.spaces[0].settings is None
    assert (found.destination.platform, found.destination.room) == ("discord", GENERAL)
    assert found.destination.thread is None
    assert found.person is not None and found.person.account == world.account
    assert (found.person.discord, found.person.email) == (ASKER, Unknown.NOT_COLLECTED)
    assert found.readers == Incomplete(ROOM_READERS_UNKNOWN), "never a partial list"
    assert found.own is not None and found.own.spaces == (WORKSPACE,)
    assert found.private_coverage is Unknown.NOT_COLLECTED
    assert found.release.policy_rev == rev and found.release.facts_generation is not None
    assert found.release.erasure is Unknown.NOT_COLLECTED
    assert _rules(found) == {("tools/delete", "deny")}
    assert rule_for(found, "tools/delete") == found.restrictions[0]


async def test_a_web_turn_is_the_person_s_own_place_found_by_their_linked_discord(
    committing_sessionmaker: Sessions,
) -> None:
    """Off Discord the person's Discord id is their linked account's. On Discord it is the one
    the entry point verified: a Discord turn that names none is decided on none."""
    async with committing_sessionmaker.begin() as s:
        tenant = await make_tenant(s)
        account = await make_account(s, tenant=tenant)
        await make_platform_principal(
            s, platform="discord", external_id=ASKER, tenant=tenant, account=account
        )
        await _facts(s, tenant.id)
        await _switch(s, tenant.id, "on")
        unlinked = (await make_account(s, tenant=tenant)).id

    found = await _decide(committing_sessionmaker, _turn(tenant.id, account.id, "web"))
    alone = await _decide(committing_sessionmaker, _turn(tenant.id, unlinked, "web"))
    unnamed = await _decide(committing_sessionmaker, _turn(tenant.id, account.id, "dm", asker=None))

    assert isinstance(found, Placed), found
    assert (found.classification, found.room_claim) == ("private", "dm")
    assert found.readers == Complete((account.id,))
    assert found.person is not None and found.person.discord == ASKER
    assert (found.destination.room, found.own) == (None, None)
    assert isinstance(alone, Placed) and alone.reason == spaces.NO_DISCORD, alone
    assert isinstance(unnamed, Placed) and unnamed.reason == spaces.NO_DISCORD, unnamed
    assert unnamed.person is not None and unnamed.person.discord is None


@pytest.mark.parametrize(
    ("named", "asker", "claim"),
    [
        (False, ASKER, "dm"),
        (False, OUTSIDER, "dm"),  # a workspace that names no Space opens it to anyone
        (True, ASKER, "dm"),
        (True, OUTSIDER, "contained"),
    ],
)
async def test_a_dm_is_the_person_s_own_place(
    world: World, committing_sessionmaker: Sessions, named: bool, asker: str, claim: str
) -> None:
    await _on(committing_sessionmaker, world)
    if named:
        async with committing_sessionmaker.begin() as s:
            await _name_spaces(s, world.tenant_id)
    dm = _turn(world.tenant_id, world.account, "dm", asker=asker)

    found = await _decide(committing_sessionmaker, dm)

    assert isinstance(found, Placed), found
    assert (found.classification, found.room_claim) == ("private", claim)
    assert found.readers == Complete((world.account,))


async def test_a_factory_on_the_caller_s_open_transaction_keeps_it_as_it_was(
    world: World,
    db_session: AsyncSession,
    db_session_factory: Sessions,
    committing_sessionmaker: Sessions,
    snapshot_seen: list[tuple[str, str]],
) -> None:
    """The snapshot is on a connection of its own: the caller's transaction stays READ
    COMMITTED and writable."""
    await _on(committing_sessionmaker, world)
    await db_session.execute(text("SELECT 1"))  # the caller holds a transaction

    found = await _decide(db_session_factory, world.turn)

    assert isinstance(found, Placed), found
    assert snapshot_seen == [("repeatable read", "on")]
    isolation = await db_session.scalar(text("SHOW transaction_isolation"))
    read_only = await db_session.scalar(text("SHOW transaction_read_only"))
    assert (isolation, read_only) == ("read committed", "off")
    await _switch(db_session, world.tenant_id, "on", key="github_user_access")


async def test_every_fact_is_of_the_moment_the_snapshot_began(
    world: World,
    committing_sessionmaker: Sessions,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Once the snapshot has read the raw facts, another transaction publishes new facts,
    adds a deny and turns Spaces off. The decision sees none of it, and its clock is read
    once, after the switch."""
    await _on(committing_sessionmaker, world)
    before = await raw_facts.read_raw_facts(committing_sessionmaker, tenant_id=world.tenant_id)
    assert before is not None
    read = place_decision.raw_facts_in

    async def then_change(session: AsyncSession, tenant_id: uuid.UUID) -> Any:
        found = await read(session, tenant_id)
        async with committing_sessionmaker.begin() as other:
            await _facts(other, tenant_id)
            other.add(_rule(tenant_id, world.workspace, "tools/delete", "deny"))
            await other.execute(
                text(f"UPDATE {FeatureValue.__tablename__} SET value = 'off' "
                     "WHERE tenant_id = :t AND key = 'spaces'"),
                {"t": tenant_id},
            )  # fmt: skip
        return found

    monkeypatch.setattr(place_decision, "raw_facts_in", then_change)
    times: list[datetime] = []

    def clock() -> datetime:
        times.append(NOW)
        return NOW

    found = await decide_operation(committing_sessionmaker, world.turn, OPERATION, clock=clock)

    assert isinstance(found, Placed), found
    assert found.release.facts_generation == before.generation
    assert rule_for(found, "tools/delete") is None
    assert len(times) == 1
    monkeypatch.undo()
    assert isinstance(await _decide(committing_sessionmaker, world.turn), Off)


async def test_a_switch_turned_off_before_the_snapshot_is_off(
    world: World, committing_sessionmaker: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The switch read sees On; another transaction turns it Off before the snapshot reads it
    again: the decision is Off, decided on nothing it read before."""
    await _on(committing_sessionmaker, world)
    read = place_decision.spaces_on
    seen: list[bool] = []

    async def then_off(session: AsyncSession, tenant_id: uuid.UUID) -> bool:
        seen.append(await read(session, tenant_id))
        if len(seen) == 1:
            async with committing_sessionmaker.begin() as other:
                await other.execute(
                    text(f"UPDATE {FeatureValue.__tablename__} SET value = 'off' "
                         "WHERE tenant_id = :t AND key = 'spaces'"),
                    {"t": tenant_id},
                )  # fmt: skip
        return seen[-1]

    monkeypatch.setattr(place_decision, "spaces_on", then_off)
    assert await _decide(committing_sessionmaker, world.turn) == Off(world.turn, OPERATION)
    assert seen == [True, False]


async def test_the_own_dm_comparison_holds_own_dm_reach(
    world: World, committing_sessionmaker: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A DM turn holds own-DM reach, so the person's own DM a room is compared with does."""
    await _on(committing_sessionmaker, world)
    calls: list[spaces.Call] = []
    decide = spaces.decide

    def spy(facts: dict[str, Any], call: spaces.Call) -> spaces.Audience:
        calls.append(call)
        return decide(facts, call)

    monkeypatch.setattr(spaces, "decide", spy)
    found = await _decide(committing_sessionmaker, world.turn)

    assert isinstance(found, Placed) and found.own is not None, found
    own = [c for c in calls if c.path == ("turn", "discord", "dm")]
    assert len(own) == 1 and own[0].reach and own[0].asker_discord == ASKER, calls


# ---- On: unplaced -------------------------------------------------------------------------------


async def test_a_room_whose_facts_went_stale_is_unplaced_for_now_and_placed_once_fresh(
    world: World, committing_sessionmaker: Sessions
) -> None:
    """Fresh for three minutes: ten minutes on, the room's readers are unknown for now; facts
    published again place it."""
    await _on(committing_sessionmaker, world)
    later = NOW + timedelta(minutes=10)

    stale = await _decide(committing_sessionmaker, world.turn, at=later)
    async with committing_sessionmaker.begin() as s:
        await _facts(s, world.tenant_id, later)
    fresh = await _decide(committing_sessionmaker, world.turn, at=later)

    assert isinstance(stale, Unplaced), stale
    assert (stale.reason, stale.established) == (spaces.STALE, False)
    assert isinstance(fresh, Placed), fresh


@pytest.mark.parametrize(
    ("caller", "reason", "established"),
    [
        ("dm held to a stale room", spaces.STALE, False),
        ("dm held to an unknown room", spaces.UNKNOWN_ROOM, False),
        ("room held to another room", spaces.HELD_ELSEWHERE, True),
        ("dm held to a room its person cannot view", spaces.HELD_ELSEWHERE, True),
    ],
)
async def test_a_held_call_is_refused_only_when_its_room_s_facts_say_so(
    world: World, committing_sessionmaker: Sessions, caller: str, reason: str, established: bool
) -> None:
    await _on(committing_sessionmaker, world)
    at = NOW + timedelta(minutes=10) if "stale" in caller else NOW
    held = {
        "dm held to a stale room": _turn(world.tenant_id, world.account, "dm", held=SMALL),
        "dm held to an unknown room": _turn(world.tenant_id, world.account, "dm", held="7"),
        "room held to another room": _turn(world.tenant_id, world.account, held=SMALL),
        "dm held to a room its person cannot view": _turn(
            world.tenant_id, world.account, "dm", held=SMALL, asker="730000000000000002"
        ),
    }[caller]

    found = await _decide(committing_sessionmaker, held, at=at)

    assert isinstance(found, Unplaced), found
    assert (found.reason, found.established) == (reason, established)


async def test_an_unknown_caller_keeps_the_workspace_space_s_deny_and_ask_only(
    world: World, committing_sessionmaker: Sessions
) -> None:
    """Never an allow, though `resolve_place` opens a workspace that names no Space to a place
    it has no decision for; a named Space's rules do not reach a call with no place."""
    async with committing_sessionmaker.begin() as s:
        await _name_spaces(s, world.tenant_id)
    north = named_space_id(world.tenant_id, "north")
    ws = world.workspace
    await _on(
        committing_sessionmaker, world,
        _rule(world.tenant_id, ws, "tools/delete", "deny"),
        _rule(world.tenant_id, ws, "tools/send", "ask"),
        _rule(world.tenant_id, ws, "tools/read", "allow"),
        _rule(world.tenant_id, north, "tools/move", "deny"),
    )  # fmt: skip

    found = await _decide(committing_sessionmaker, CallPlace.unknown(world.tenant_id, "discord"))

    assert isinstance(found, Unplaced), found
    assert found.established, found
    assert _rules(found) == {("tools/delete", "deny"), ("tools/send", "ask")}


async def test_unplaced_with_no_workspace_space_keeps_every_named_space_s_deny_and_ask(
    committing_sessionmaker: Sessions,
) -> None:
    async with committing_sessionmaker.begin() as s:
        tenant = await make_tenant(s)
        await _switch(s, tenant.id, "on")
        await _name_spaces(s, tenant.id)
        north, south = named_space_id(tenant.id, "north"), named_space_id(tenant.id, "south")
        s.add_all(
            [
                _rule(tenant.id, north, "tools/delete", "deny"),
                _rule(tenant.id, south, "tools/send", "ask"),
                _rule(tenant.id, south, "tools/read", "allow"),
            ]
        )

    found = await _decide(committing_sessionmaker, CallPlace.unknown(tenant.id, "discord"))

    assert isinstance(found, Unplaced), found
    assert _rules(found) == {("tools/delete", "deny"), ("tools/send", "ask")}


async def test_a_call_nothing_placed_reaches_no_space_even_where_resolve_place_opens_one(
    world: World, committing_sessionmaker: Sessions
) -> None:
    """`resolve_place` opens a workspace that names no Space to a place it has no decision
    for, as `spaces.decide` does; that stays as it is for its callers (pinned here). The
    decision does not: a call it cannot place reaches no allow."""
    await _on(
        committing_sessionmaker, world,
        _rule(world.tenant_id, world.workspace, "tools/read", "allow"),
    )  # fmt: skip
    async with committing_sessionmaker() as s:
        unknown = Place(world.tenant_id, "discord", NoRoom("none"), None, known=False)
        today = await resolve_place(s, unknown)
    assert today.place.standing is not None and today.place.standing.spaces == (WORKSPACE,)

    found = await _decide(committing_sessionmaker, CallPlace.unknown(world.tenant_id, "discord"))

    assert isinstance(found, Unplaced) and found.restrictions == (), found


# ---- Which rules hold ------------------------------------------------------------------------


async def test_a_dm_held_to_a_room_takes_that_room_s_rules(
    world: World, committing_sessionmaker: Sessions
) -> None:
    """A DM held to `GENERAL` is judged by `GENERAL`'s room-only deny while it answers in the
    DM; the same DM unheld is not."""
    await _on(
        committing_sessionmaker, world,
        _rule(world.tenant_id, world.workspace, "tools/delete", "deny", room=GENERAL),
    )  # fmt: skip

    alone = await _decide(committing_sessionmaker, _turn(world.tenant_id, world.account, "dm"))
    found = await _decide(
        committing_sessionmaker, _turn(world.tenant_id, world.account, "dm", held=GENERAL)
    )

    assert isinstance(alone, Placed) and isinstance(found, Placed), (alone, found)
    assert rule_for(alone, "tools/delete") is None
    assert _rules(found) == {("tools/delete", "deny")}
    assert (found.destination.kind, found.destination.room) == ("dm", GENERAL)


@pytest.mark.parametrize("shape", ["workspace space", "named spaces only"])
async def test_an_agent_s_own_rule_no_space_holds_yet_narrows_everywhere(
    world: World, committing_sessionmaker: Sessions, shape: str
) -> None:
    """The agent's deny and ask that no Space holds yet beat a Space's allow where the call
    is placed, and hold where it is not; another agent's do not, and its allow opens nothing."""
    space = world.workspace
    if shape == "named spaces only":
        async with committing_sessionmaker.begin() as s:
            await s.execute(text("DELETE FROM spaces WHERE id = :id"), {"id": world.workspace})
            await _name_spaces(s, world.tenant_id)
            await mark_prepared(s, tenant_id=world.tenant_id, default_agent_name="default", now=NOW)
            await set_fields(
                s,
                tenant_id=world.tenant_id,
                scope=ChannelScopeRef(tenant_id=world.tenant_id, channel_id=GENERAL),
                agent_name="researcher",
            )
            held = room_set_id(world.tenant_id, "researcher")
            claimed = _rule(world.tenant_id, None, "tools/archive", "deny")
            claimed.space_id = held
            s.add(claimed)
        space = named_space_id(world.tenant_id, "north")
    await _on(
        committing_sessionmaker, world,
        _rule(world.tenant_id, space, "tools/delete", "allow"),
        _rule(world.tenant_id, None, "tools/delete", "deny"),
        _rule(world.tenant_id, None, "tools/send", "ask"),
        _rule(world.tenant_id, None, "tools/read", "allow"),
        _rule(world.tenant_id, None, "tools/move", "deny", agent="agent_b"),
    )  # fmt: skip

    placed = await _decide(committing_sessionmaker, world.turn)
    nowhere = await _decide(committing_sessionmaker, CallPlace.unknown(world.tenant_id, "discord"))
    other = await _decide(
        committing_sessionmaker, world.turn, dataclasses.replace(OPERATION, agent="agent_c")
    )

    assert isinstance(placed, Placed) and isinstance(nowhere, Unplaced), (placed, nowhere)
    for found in (placed, nowhere):
        assert _rules(found) == {("tools/delete", "deny"), ("tools/send", "ask")}
    assert isinstance(other, Placed), other
    assert _rules(other) == {("tools/delete", "allow")}


async def test_a_renamed_tool_s_new_row_hides_its_old_one_before_anything_is_dropped(
    world: World, committing_sessionmaker: Sessions
) -> None:
    """The old key's deny holds under the new name until a row under the new key, even a
    cleared one, replaces it."""
    old, new = next(iter(RENAMED_DAIMON_TOOLS.items()))
    daimon = "https://daimon.example.com/mcp"
    operation = Operation(AGENT, DAIMON_SERVER_NAME, daimon, new)
    old_key, new_key = f"{DAIMON_SERVER_NAME}/{old}", f"{DAIMON_SERVER_NAME}/{new}"
    await _on(
        committing_sessionmaker,
        world,
        _rule(world.tenant_id, world.workspace, old_key, "deny", url=daimon),
    )
    nowhere = CallPlace.unknown(world.tenant_id, "discord")

    kept = await _decide(committing_sessionmaker, world.turn, operation)
    kept_nowhere = await _decide(committing_sessionmaker, nowhere, operation)
    async with committing_sessionmaker.begin() as s:
        s.add(_rule(world.tenant_id, world.workspace, new_key, None, url=daimon))
    cleared = await _decide(committing_sessionmaker, world.turn, operation)
    cleared_nowhere = await _decide(committing_sessionmaker, nowhere, operation)

    for found in (kept, kept_nowhere):
        assert isinstance(found, Placed | Unplaced), found
        assert _rules(found) == {(new_key, "deny")}
        assert rule_for(found, old_key) == rule_for(found, new_key)
    for found in (cleared, cleared_nowhere):
        assert isinstance(found, Placed | Unplaced), found
        assert found.restrictions == ()


async def test_rules_are_of_the_operation_s_server_alone(
    world: World, committing_sessionmaker: Sessions
) -> None:
    """Rules are found by the server's address and the tool, whatever name the agent
    attached the server under: the same address attached as `team-data` is the same server,
    and the strictest of its names' rules holds under the operation's own key. Another
    server's rule for a tool of the same name does not."""
    other = "https://other.example.com/mcp"
    await _on(
        committing_sessionmaker, world,
        _rule(world.tenant_id, world.workspace, "tools/delete", "allow"),
        _rule(world.tenant_id, world.workspace, "team-data/delete", "deny"),
        _rule(world.tenant_id, world.workspace, "team-data/send", "ask"),
        _rule(world.tenant_id, world.workspace, "tools/read", "deny", url=other),
        _rule(world.tenant_id, world.workspace, "other/move", "deny", url=other),
    )  # fmt: skip
    found = await _decide(committing_sessionmaker, world.turn)
    assert isinstance(found, Placed), found
    assert _rules(found) == {("tools/delete", "deny"), ("tools/send", "ask")}
    assert rule_for(found, "tools/delete") == Restriction("tools/delete", "deny", "chat")


# ---- A read that fails ----------------------------------------------------------------------


async def test_an_unreadable_policy_is_unreadable_and_not_retryable(
    world: World, committing_sessionmaker: Sessions
) -> None:
    await _on(committing_sessionmaker, world)
    async with committing_sessionmaker.begin() as s:
        s.add(TenantAccessPolicyRecord(tenant_id=world.tenant_id, policy={"spaces": "not a map"}))

    found = await _decide(committing_sessionmaker, world.turn)

    assert found == Unreadable(world.turn, OPERATION, "policy", retryable=False)


def _connecting(engine: AsyncEngine, connect: Callable[..., Awaitable[object]]) -> None:
    """Have `engine` open each new connection with `connect` (asyncpg's arguments)."""

    def creator(_dialect: Any, _record: Any, _args: Any, params: dict[str, Any]) -> None:
        params["async_creator_fn"] = connect

    event.listen(engine.sync_engine, "do_connect", creator)


@pytest.mark.parametrize(
    "refusal",
    [
        ConnectionRefusedError("nothing listens there"),
        # During a failover no server is the kind asked for: the driver's own error, which
        # is none of SQLAlchemy's.
        asyncpg.TargetServerAttributeNotMatched("no primary server"),
    ],
    ids=["refused", "driver refusal"],
)
async def test_a_refusal_at_checkout_is_unreadable_and_the_next_read_recovers(
    world: World, db_preflight: DatabasePreflight, db_schema: str, refusal: Exception
) -> None:
    """A connection refused as the pool opens it decides nothing: no Off, no On. The same
    engine reads again once the database answers."""
    engine = build_test_engine(db_preflight.url, db_schema, poolclass=NullPool)
    refusals = [refusal]

    async def connect(*args: Any, **kwargs: Any) -> object:
        if refusals:
            raise refusals.pop()
        return await asyncpg.connect(*args, **kwargs)

    _connecting(engine, connect)
    try:
        found = await _decide(async_sessionmaker(engine), world.turn)
        again = await _decide(async_sessionmaker(engine), world.turn)
    finally:
        await engine.dispose()
    assert found == Unreadable(world.turn, OPERATION, "switch", retryable=True)
    assert again == Off(world.turn, OPERATION)


@pytest_asyncio.fixture
async def locker(db_preflight: DatabasePreflight, db_schema: str) -> AsyncIterator[AsyncSession]:
    """Another transaction, on a connection outside the test pool, that will lock the
    switch's table or row and can watch who waits for it."""
    engine = build_test_engine(db_preflight.url, db_schema, poolclass=NullPool)
    try:
        async with AsyncSession(engine) as session, session.begin():
            yield session
    finally:
        await engine.dispose()


async def _lock(locker: AsyncSession) -> None:
    await locker.execute(text(f"LOCK TABLE {FeatureValue.__tablename__} IN ACCESS EXCLUSIVE MODE"))


async def test_a_switch_row_held_for_update_is_read_as_committed(
    world: World,
    committing_sessionmaker: Sessions,
    locker: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Another transaction holds the switch's row `FOR UPDATE` and has turned it On without
    committing. A plain read waits for no row lock: the decision is the committed Off."""
    monkeypatch.setattr(place_decision, "SWITCH_STATEMENT_TIMEOUT_MS", LIMIT_MS)
    async with committing_sessionmaker.begin() as s:
        await _switch(s, world.tenant_id, "off")
    row = f"FROM {FeatureValue.__tablename__} WHERE tenant_id = :t AND key = 'spaces'"
    await locker.execute(text(f"SELECT 1 {row} FOR UPDATE"), {"t": world.tenant_id})
    await locker.execute(
        text(f"UPDATE {FeatureValue.__tablename__} SET value = 'on' WHERE tenant_id = :t "
             "AND key = 'spaces'"),
        {"t": world.tenant_id},
    )  # fmt: skip
    found = await _decide(committing_sessionmaker, world.turn)
    await locker.rollback()
    assert found == Off(world.turn, OPERATION)


@contextmanager
def _sleeping_in(engine: AsyncEngine, table: str) -> Iterator[None]:
    """Every statement on `engine` that reads `table` sleeps half a second in the database."""

    def slow(_conn: Any, _cursor: Any, statement: str, parameters: Any, *_: Any) -> Any:
        return statement.replace(f"FROM {table}", f"FROM pg_sleep(0.5), {table}", 1), parameters

    event.listen(engine.sync_engine, "before_cursor_execute", slow, retval=True)
    try:
        yield
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", slow)


async def _connection_state(engine: AsyncEngine) -> tuple[object, object]:
    """The statement limit and server process of the connection the pool hands out next."""
    async with engine.connect() as c:
        return await c.scalar(text("SHOW statement_timeout")), await c.scalar(
            text("SELECT pg_backend_pid()")
        )


@pytest.mark.parametrize("held", ["table locked", "statement sleeps"])
async def test_a_switch_statement_the_database_ends_is_unreadable_and_leaves_nothing_changed(
    world: World,
    committing_sessionmaker: Sessions,
    db_session: AsyncSession,
    db_session_factory: Sessions,
    locker: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    held: str,
) -> None:
    """The switch's table is locked `ACCESS EXCLUSIVE` by another transaction, or the
    workspace read sleeps in the database: the database ends the statement at the limit
    (`57014`, a statement timeout) and the decision is retryable `Unreadable`. The caller's
    factory is bound to its open transaction, which holds a write not yet committed, so the
    read ran on the pool's one other connection. That connection comes back with its own
    statement limit, after the failed read and after the next one, which reads on the same
    pool; the caller writes again and commits both."""
    monkeypatch.setattr(place_decision, "SWITCH_STATEMENT_TIMEOUT_MS", LIMIT_MS)
    engine = cast("AsyncEngine", committing_sessionmaker.kw["bind"])
    first = await make_tenant(db_session)
    before = await _connection_state(engine)
    read = place_decision.spaces_on
    ended: list[object] = []

    async def watched(session: AsyncSession, tenant_id: uuid.UUID) -> bool:
        try:
            return await read(session, tenant_id)
        except DBAPIError as err:
            ended.append(getattr(err.orig, "sqlstate", None))
            raise

    monkeypatch.setattr(place_decision, "spaces_on", watched)
    with _sleeping_in(engine, "tenants") if held == "statement sleeps" else nullcontext():
        if held == "table locked":
            await _lock(locker)
        async with asyncio.timeout(5):  # a guard only: the database ends it at the limit
            found = await _decide(db_session_factory, world.turn)
    await locker.rollback()

    assert found == Unreadable(world.turn, OPERATION, "switch", retryable=True)
    assert ended == ["57014"], ended
    assert await _connection_state(engine) == before
    assert await _decide(db_session_factory, world.turn) == Off(world.turn, OPERATION)
    assert await _connection_state(engine) == before
    second = await make_tenant(db_session)
    await db_session.commit()
    async with committing_sessionmaker() as s:
        kept = await s.scalars(select(Tenant.id).where(Tenant.id.in_([first.id, second.id])))
        assert set(kept) == {first.id, second.id}


async def test_a_full_pool_is_unreadable_at_the_pool_s_timeout_and_the_next_read_recovers(
    world: World, db_preflight: DatabasePreflight, db_schema: str
) -> None:
    """No connection comes free before the pool's own timeout: `Unreadable`, never Off. Once
    one is free, the same pool reads."""
    engine = build_test_engine(
        db_preflight.url, db_schema, pool_size=1, max_overflow=0, pool_timeout=0.05
    )
    sessions = async_sessionmaker(engine)
    try:
        async with engine.connect():
            found = await _decide(sessions, world.turn)
        again = await _decide(sessions, world.turn)
    finally:
        await engine.dispose()
    assert found == Unreadable(world.turn, OPERATION, "switch", retryable=True)
    assert again == Off(world.turn, OPERATION)


async def test_a_switch_read_whose_session_fails_as_it_ends_is_unreadable(
    world: World, committing_sessionmaker: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The read's session fails as it closes, after the switch was read: the read failed, so
    the decision is retryable `Unreadable`, logged by the failure's type and never raised."""
    close = AsyncSession.close

    async def failing(self: AsyncSession) -> None:
        await close(self)
        raise OSError("the connection went away as it was handed back")

    monkeypatch.setattr(AsyncSession, "close", failing)
    with capture_logs() as logs:
        found = await _decide(committing_sessionmaker, world.turn)
    monkeypatch.undo()
    assert found == Unreadable(world.turn, OPERATION, "switch", retryable=True)
    assert [e.get("error_type") for e in logs if e["event"].startswith("place_decision.")] == [
        "OSError"
    ]


async def test_a_caller_cancelled_mid_read_is_cancelled_and_the_next_read_recovers(
    world: World,
    committing_sessionmaker: Sessions,
    locker: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling the caller is not a failed read: it is never swallowed into a decision.
    The limit is long so the read is still waiting when the test cancels it; it is never
    waited out."""
    monkeypatch.setattr(place_decision, "SWITCH_STATEMENT_TIMEOUT_MS", 30_000)
    await _lock(locker)
    reading = asyncio.create_task(_decide(committing_sessionmaker, world.turn))
    async with asyncio.timeout(5):  # until the read waits on the lock
        while not await locker.scalar(
            text("SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = "
                 f"'{FeatureValue.__tablename__}'::regclass")
        ):  # fmt: skip
            await asyncio.sleep(0.01)
    reading.cancel()
    with pytest.raises(asyncio.CancelledError):
        await reading
    await locker.rollback()
    assert isinstance(await _decide(committing_sessionmaker, world.turn), Off)


# ---- What a decision is ---------------------------------------------------------------------


@pytest.mark.parametrize("configured", [False, True], ids=["workspace", "selected-block"])
async def test_a_decision_is_an_ordinary_frozen_value_holding_nothing_to_resolve_from(
    world: World, committing_sessionmaker: Sessions, configured: bool
) -> None:
    """Frozen and slotted, made of tuples, strings, numbers and enums: no mapping, list,
    set, `Place`, `Spaces` or `Standing`. Copies and pickles are equal values; that is all
    they are (what a made one can do is tested where the claim is signed)."""
    if configured:
        caller = await _receiver_place(
            world, committing_sessionmaker, "member", attached={"tools": {"enabled": False}}
        )
        async with committing_sessionmaker.begin() as s:
            north = named_space_id(world.tenant_id, "north")
            s.add(_rule(world.tenant_id, north, "tools/delete", "deny"))
    else:
        await _on(
            committing_sessionmaker, world,
            _rule(world.tenant_id, world.workspace, "tools/delete", "deny"),
        )  # fmt: skip
        caller = world.turn
    found = await _decide(committing_sessionmaker, caller)
    nowhere = await _decide(committing_sessionmaker, CallPlace.unknown(world.tenant_id))
    assert isinstance(found, Placed) and isinstance(nowhere, Unplaced), (found, nowhere)
    if configured:
        assert found.spaces[0].settings == '{"enabled":false}'

    def held(value: object) -> None:
        assert not isinstance(value, dict | list | set | Place | Spaces | Standing), value
        if dataclasses.is_dataclass(value):
            assert not hasattr(value, "__dict__"), f"{type(value).__name__} is slotted"
            for f in dataclasses.fields(value):
                held(getattr(value, f.name))
        elif isinstance(value, tuple):
            for item in cast("tuple[object, ...]", value):
                held(item)

    for decision in (found, nowhere, Off(world.turn, OPERATION)):
        held(decision)
        assert pickle.loads(pickle.dumps(decision)) == decision
    with pytest.raises(dataclasses.FrozenInstanceError):
        found.room_claim = "dm"  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        found.restrictions[0].rule = "allow"  # type: ignore[misc]
    with pytest.raises(ValueError, match="names no tool"):
        Operation(AGENT, "tools", TOOLS, "delete", listing=True)


async def _receiver_place(
    world: World,
    committing_sessionmaker: Sessions,
    case: str,
    *,
    attached: tuple[str, ...] | Mapping[str, object] = ("tools",),
    at: datetime = NOW,
) -> CallPlace:
    team, other = "710000000000000001", "710000000000000004"
    thread_id = "720000000000000004"
    roles = {**FACTS.roles, other: 0}
    members, channels = FACTS.members, FACTS.channels[:-1]
    if case != "missing_thread":
        channels = (*channels, raw_facts.Channel(thread_id, 11, GENERAL))
    if case == "outsider":
        roles[FACTS.guild_id] = 1024
        members = (*members, raw_facts.Member("730000000000000008", ()))
    if case == "non_internal_viewer":
        roles[other] = 1024
        members = (*members, raw_facts.Member("730000000000000008", (other,)))
    if case == "empty":
        members = ()
    if case == "unpinned_space":
        general = next(c for c in channels if c.id == GENERAL)
        channels = tuple(
            dataclasses.replace(general, id=SMALL) if c.id == SMALL else c for c in channels
        )
        channels = (*channels, dataclasses.replace(general, id=PINNED_ROOM))
    facts = dataclasses.replace(FACTS, roles=roles, channels=channels, members=members)
    north = {"member_roles": [team], "rooms": [GENERAL], "mcp_servers": attached}
    if isinstance(attached, Mapping):
        north["meetings"] = ["old-setting"]
    if case == "guest":
        north.update(member_roles=[other], guest_roles=[team])
    if case == "non_internal_viewer":
        north["guest_roles"] = [other]
    if case in ("unpinned_space", "multiple"):
        north["rooms"] = []
    policy = {
        **from_yaml_spaces(
            {
                "north": north,
                "south": {
                    "member_roles": [other if case == "unpinned_space" else team],
                    "rooms": [PINNED_ROOM] if case == "unpinned_space" else [],
                },
            }
        ),
        "internal_role_ids": [team],
    }
    async with committing_sessionmaker.begin() as s:
        await _switch(s, world.tenant_id, "off" if case == "disabled" else "on")
        if case == "unreadable":
            s.add(TenantAccessPolicyRecord(tenant_id=world.tenant_id, policy={"spaces": "bad"}))
        else:
            await set_access_policy(
                s, tenant_id=world.tenant_id, policy=TenantAccessPolicy.model_validate(policy)
            )
        await put_named_spaces(
            s,
            tenant_id=world.tenant_id,
            rooms={
                "north": tuple(north["rooms"]),
                "south": (PINNED_ROOM,) if case == "unpinned_space" else (),
            },
        )
        generation = await audience_facts.publish_facts(
            s, tenant_id=world.tenant_id, rooms={}, now=at, fresh_until=at + timedelta(minutes=3)
        )
        await raw_facts.replace_raw_facts(
            s, tenant_id=world.tenant_id, facts=facts, generation=generation, now=at
        )
    in_thread = case != "ordinary_room"
    return dataclasses.replace(
        world.turn,
        room_id=SMALL if case == "wrong_parent" else GENERAL,
        thread_id=thread_id if in_thread else None,
        public_thread=in_thread,
        held=None if case == "wrong_parent" else GENERAL,
    )


async def test_placement_carries_only_the_selected_attachment_settings(
    world: World, committing_sessionmaker: Sessions
) -> None:
    caller = await _receiver_place(
        world,
        committing_sessionmaker,
        "member",
        attached={
            "tools": {"scope": ["north"], "enabled": False},
            "archive": {"scope": ["other"]},
            "empty": {},
        },
    )
    for server, expected in (
        ("tools", '{"enabled":false,"scope":["north"]}'),
        ("archive", '{"scope":["other"]}'),
        ("empty", "{}"),
        ("missing", None),
    ):
        operation = dataclasses.replace(OPERATION, server=server)
        found = await _decide(committing_sessionmaker, caller, operation)
        assert isinstance(found, Placed), found
        (opened,) = found.spaces
        assert opened.name == "north"
        assert set(opened.servers) == {"tools", "archive", "empty"}
        assert opened.settings == expected


@pytest.mark.parametrize(
    ("case", "standing", "internal"),
    [
        ("member", "member", True),
        ("guest", "guest", True),
        ("outsider", None, False),
        ("empty", None, False),
        ("stale", None, False),
        ("missing_thread", "member", False),
        ("non_internal_viewer", "member", False),
        ("ordinary_room", "member", False),
        ("unpinned_space", "member", True),
    ],
)
async def test_public_thread_receiver_requires_positive_space_evidence(
    world: World, committing_sessionmaker: Sessions, case: str, standing: str | None, internal: bool
) -> None:
    caller = await _receiver_place(world, committing_sessionmaker, case)
    found = await _decide(
        committing_sessionmaker, caller, at=NOW + timedelta(minutes=4) if case == "stale" else NOW
    )
    if case == "stale":
        assert type(found) is Unplaced, found
        assert (found.reason, found.established) == (spaces.STALE, False)
        return
    assert type(found) is Placed, found
    assert found.standing == standing and found.all_readers_internal is internal, found
    assert found.fits is (
        case
        in ("member", "non_internal_viewer", "ordinary_room", "missing_thread", "unpinned_space")
    )
    assert found.thread_confirmed is (
        case in ("member", "guest", "non_internal_viewer", "unpinned_space")
    )
    if case in ("outsider", "empty"):
        assert (found.classification, found.reason, found.spaces) == (
            "outside",
            spaces.OUTSIDE_SPACE if case == "outsider" else spaces.GUEST_ONLY,
            (),
        )
    else:
        assert (found.classification, found.reason) == ("space", spaces.IN_SPACE)
        assert [(space.name, space.servers) for space in found.spaces] == [("north", ("tools",))]
    if case == "unpinned_space":
        prefix = f"discord:{FACTS.guild_id}:"
        assert {prefix + GENERAL, prefix + SMALL} <= set(found.history.rooms)
        assert prefix + PINNED_ROOM not in found.history.rooms


def _receiver_settings(
    *,
    second: bool = False,
    scoped: bool = False,
    personal: bool = False,
    writes: tuple[str, ...] = (),
    sibling_scoped: bool | None = None,
):
    from daimon.core.config import Settings

    from .test_door_selection import REVISE

    def declaration(name: str) -> dict[str, object]:
        return {
            "name": name,
            "url": f"https://service.example/{name}",
            "issuer": "example",
            "audience": name,
            "agents": ["reader"],
            "workspaces": [f"discord:{FACTS.guild_id}"],
            "channel_scoped": scoped,
            "door": {
                "personal_claims": personal,
                "cards": {tool: REVISE for tool in writes},
                "tools": [
                    ["summary", "read"],
                    ["totals", "read"],
                    ["submit", "write"],
                    ["review", "needs_a_person"],
                    ["item-a", "read"],
                    ["item-b", "read"],
                    ["item-c", "read"],
                    *([name, "write"] for name in writes),
                ],
            },
        }

    return Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "mcp": {"public_url": "https://host.example/mcp"},
            "mcp_identity": {
                "servers": [
                    declaration("reports"),
                    *([declaration("totals")] if second else []),
                    *(
                        [
                            {
                                "name": "other",
                                "url": "https://service.example/other",
                                "issuer": "example",
                                "audience": "other",
                                "channel_scoped": sibling_scoped,
                            }
                        ]
                        if sibling_scoped is not None
                        else []
                    ),
                ]
            },
        }
    )


@pytest.mark.parametrize(
    "case",
    [
        "member",
        "missing_thread",
        "wrong_parent",
        "ordinary_room",
        "stale",
        "guest",
        "outsider",
        "empty",
        "unpinned_space",
        "unattached",
        "multiple",
        "disabled",
        "unreadable",
        "non_internal_viewer",
        "wrong_agent",
        "scoped",
        "stale_registration",
        "wrong_address",
        "local_agent",
        "unscoped_sibling",
        "scoped_sibling",
        "no_explicit_choice",
    ],
)
async def test_receiver_selection_requires_attached_member_space(
    world: World, committing_sessionmaker: Sessions, case: str
) -> None:
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.door_selection import DoorRequest, placed_doors
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.testing.ma_models import ma_agent

    attached = ("reports", "totals") if case != "unattached" else ()
    caller = await _receiver_place(world, committing_sessionmaker, case, attached=attached)
    settings = _receiver_settings(
        second=True,
        scoped=case == "scoped",
        sibling_scoped={"unscoped_sibling": False, "scoped_sibling": True}.get(case),
    )
    reports, totals = eligible_door_registrations(settings)
    candidates = (totals, reports, totals)
    if case == "stale_registration":
        candidates = (dataclasses.replace(reports, digest="stale"),)
    if case == "wrong_address":
        candidates = (dataclasses.replace(reports, upstream_url="https://service.example/other"),)
    if case == "no_explicit_choice":
        candidates = ()
    agent = ma_agent(
        id="dm_agent_a" if case == "local_agent" else AGENT,
        name="other" if case == "wrong_agent" else "reader",
        mcp_servers=[
            {
                "name": "other",
                "type": "url",
                "url": "https://host.example/mcp-identity/other",
            }
        ]
        if case in {"unscoped_sibling", "scoped_sibling"}
        else [],
    )
    found = await placed_doors(
        committing_sessionmaker,
        DoorRequest(settings, candidates, caller),
        agent=agent,
        policy=ToolSafetyPolicy(),
        clock=_clock(NOW + timedelta(minutes=4) if case == "stale" else NOW),
    )
    assert tuple(choice.registration.name for choice in found) == (
        ("reports", "totals")
        if case in ("member", "unpinned_space", "non_internal_viewer", "unscoped_sibling")
        else ()
    ), f"selection needs an attached Space and internal readers ({case})"


@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("wildcard", [None, "ask", "deny"])
async def test_receiver_selection_keeps_only_permitted_declared_reads(
    world: World, committing_sessionmaker: Sessions, enabled: bool, wildcard: str | None
) -> None:
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.door_selection import DoorRequest, placed_doors
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.testing.ma_models import ma_agent

    caller = await _receiver_place(
        world, committing_sessionmaker, "unpinned_space", attached=("reports",)
    )
    settings = _receiver_settings()
    (reports,) = eligible_door_registrations(settings)
    space = named_space_id(world.tenant_id, "north")
    async with committing_sessionmaker.begin() as s:
        for tool, rule in [
            ("summary", "allow"),
            ("totals", "allow"),
            ("item-a", "ask"),
            ("item-b", "deny"),
            ("submit", "allow"),
            ("review", "allow"),
            ("*", wildcard),
        ]:
            s.add(_rule(world.tenant_id, space, f"reports/{tool}", rule, url=reports.local_url))
    policy = ToolSafetyPolicy(
        enabled=enabled,
        denied=("reports/item-c",),
        effects={
            "reports": "write",
            "reports/summary": "read",
            "reports/item-a": "read",
            "reports/item-b": "read",
            "reports/item-c": "read",
            "reports/submit": "read",
            "reports/review": "read",
        },
    )
    found = await placed_doors(
        committing_sessionmaker,
        DoorRequest(settings, (reports,), caller),
        agent=ma_agent(name="reader"),
        policy=policy,
        clock=_clock(),
    )
    assert tuple(choice.reads for choice in found) == (
        (("summary",),) if wildcard is None else ()
    ), "declared reads still obey explicit operator effects and Space restrictions"


_BOTH = (("summary",), ("revise",))
_READ_ONLY = (("summary",), ())


@pytest.mark.parametrize("room_case", ["unpinned_space", "non_internal_viewer"])
@pytest.mark.parametrize(
    ("exact", "wildcard", "denied", "expected"),
    [
        (None, None, (), _BOTH),
        ("allow", "allow", (), _BOTH),
        ("ask", "allow", (), _BOTH),
        ("deny", "allow", (), _READ_ONLY),
        ("allow", "allow", ("reports/revise",), _READ_ONLY),
        # With no permitted read the session stays ordinary, whatever the write's own rule.
        ("allow", "ask", (), None),
        ("ask", "deny", (), None),
        ("deny", "ask", (), None),
        ("allow", "allow", ("reports",), None),
        ("ask", "allow", ("reports/summary",), None),
    ],
)
async def test_write_selection_requires_human_authority(
    world: World,
    committing_sessionmaker: Sessions,
    exact: str | None,
    wildcard: str | None,
    denied: tuple[str, ...],
    expected: tuple[tuple[str, ...], tuple[str, ...]] | None,
    room_case: str,
) -> None:
    from daimon.core.door_selection import DoorChoice, DoorRequest, door_pair, placed_doors

    from .test_door_selection import REVISE, _settings

    writes = [["revise", "write"], ["send_mail", "needs_a_person"], ["submit", "write"]]
    held = await _receiver_place(world, committing_sessionmaker, room_case, attached=("reports",))
    assert held.held == GENERAL
    caller = dataclasses.replace(held, held=None)
    policy = ToolSafetyPolicy(
        enabled=False,
        denied=denied,
        effects={"reports/revise": "read"},
        unattended_writes=("*",),
    )

    async def place(caller: CallPlace, tools: list[list[str]]) -> tuple[DoorChoice, ...]:
        settings = _settings(
            reports={
                "workspaces": [f"discord:{FACTS.guild_id}"],
                "door": {"tools": tools, "cards": {"revise": REVISE}},
            }
        )
        return await placed_doors(
            committing_sessionmaker,
            DoorRequest(settings, eligible_door_registrations(settings), caller),
            agent=ma_agent(id=AGENT, name="reader"),
            policy=policy,
            clock=_clock(),
        )

    space = named_space_id(world.tenant_id, "north")
    url = "https://host.example/mcp-identity/reports"
    async with committing_sessionmaker.begin() as writer:
        for tool, rule in (("revise", exact), ("*", wildcard)):
            if rule is not None:
                writer.add(_rule(world.tenant_id, space, f"reports/{tool}", rule, url=url))

    assert await place(caller, writes) == (), "a receiver that declares no read is not installed"
    mixed = [["summary", "read"], *writes]
    found = await place(caller, mixed)
    in_room = await place(held, mixed)
    if expected is None:
        assert found == in_room == ()
        return
    (choice,) = found
    assert (choice.reads, choice.writes) == (
        _READ_ONLY if room_case == "non_internal_viewer" else expected
    )
    (kept,) = in_room
    assert (kept.reads, kept.writes) == _READ_ONLY, "a session held to a room gets no write"
    server, toolset = door_pair(choice)
    assert server.url == url
    assert toolset.model_dump(exclude_unset=True) == {
        "type": "mcp_toolset",
        "mcp_server_name": "reports",
        "default_config": {"enabled": False, "permission_policy": {"type": "always_ask"}},
        "configs": [
            {"name": name, "enabled": True, "permission_policy": {"type": "always_ask"}}
            for name in (*choice.reads, *choice.writes)
        ],
    }


@pytest_asyncio.fixture
async def personal_read(world: World, committing_sessionmaker: Sessions):
    from daimon.core.personal_tools import personal_tools_in

    await _receiver_place(world, committing_sessionmaker, "multiple", attached=("reports",))
    settings = _receiver_settings(personal=True)
    (registration,) = eligible_door_registrations(settings)
    (declaration,) = settings.mcp_identity.doors
    async with committing_sessionmaker.begin() as session:
        tenant = await get_tenant(session, world.tenant_id)
        account = await get_account(session, world.account)
        assert tenant is not None and account is not None, "the fixture created a workspace member"
        await make_platform_principal(
            session, platform="discord", external_id=ASKER, tenant=tenant, account=account
        )
        policy = await load_access_policy(session, tenant_id=world.tenant_id)
        policy = TenantAccessPolicy.model_validate(
            {
                **policy.model_dump(),
                "channel_rules": {GENERAL: {"readers": "own", "writers": "own"}},
                "agent_rules": {"home": {"runs_in": [GENERAL]}, "channel": {"runs_in": [SMALL]}},
            }
        )
        await set_access_policy(session, tenant_id=world.tenant_id, policy=policy)
    async with committing_sessionmaker() as session:
        caller = of_personal(world.tenant_id, person=world.account)
        calculation = await calculate_place_in(
            session,
            caller,
            now=NOW,
            raw=await raw_facts.raw_facts_in(session, world.tenant_id),
            policy=await load_access_policy(session, tenant_id=world.tenant_id),
            mode="off",
            room_facts={},
            public_threads={},
        )
        yield partial(
            personal_tools_in,
            session,
            calculation=calculation,
            declaration=declaration,
            registration=registration,
            responder="reader",
            is_admin=False,
            safety=ToolSafetyPolicy(),
            tool=None,
            arguments=None,
        )


async def test_personal_read_requires_a_visible_permitted_agent(
    world: World, committing_sessionmaker: Sessions, personal_read
) -> None:
    owned = await create_owned_agent(
        None,
        AgentSpec(name="reader", model=ModelRef(provider="selfhosted", id="example")),
        scope=resource_scope(tenant_id=str(world.tenant_id), account_id=str(world.account)),
        records=committing_sessionmaker,
    )
    agents = (
        ma_agent(
            id="agent-a",
            name="reader",
            tenant_id=world.tenant_id,
            metadata={MA_METADATA_KEY_NAME: "alternate"},
        ),
        ma_agent(
            id="agent-b",
            name="reader",
            tenant_id=world.tenant_id,
            metadata={MA_METADATA_KEY_NAME: "home"},
        ),
        ma_agent(
            id="agent-c",
            name="reader",
            tenant_id=world.tenant_id,
            metadata={MA_METADATA_KEY_NAME: "channel"},
        ),
        ma_agent(
            id="agent-d",
            name="other",
            tenant_id=world.tenant_id,
            metadata={MA_METADATA_KEY_NAME: "reader"},
        ),
        ma_agent(
            id="agent-e", name="reader", metadata={MA_METADATA_KEY_TENANT: str(world.tenant_id)}
        ),
        owned,
    )
    visible = await personal_read(agents=agents)
    assert visible is not None, "the workspace responder is permitted"
    assert visible.agents == ("agent-a", "agent-e", owned.id), "home and channel pins apply"
    admin = await personal_read(agents=agents, is_admin=True, responder=None)
    assert admin is not None, "an administrator needs no default responder"
    assert admin.agents == ("agent-a", "agent-c", "agent-e", owned.id), "home stays private"
    alias = await personal_read(agents=agents, responder="alternate")
    assert alias is not None and alias.agents == ("agent-a",), "an alias can match the responder"
    assert await personal_read(agents=agents, responder=None) is None, "a member needs a responder"


async def test_personal_policy_keeps_every_qualifying_agents_restrictions(
    world: World, committing_sessionmaker: Sessions, personal_read
) -> None:
    from daimon.core.personal_tools import PersonalTools

    registration = personal_read.keywords["registration"]
    first = ma_agent(id="agent-a", name="reader", tenant_id=world.tenant_id)
    second = ma_agent(id="agent-b", name="reader", tenant_id=world.tenant_id)
    async with committing_sessionmaker.begin() as session:
        session.add_all(
            [
                _rule(
                    world.tenant_id,
                    None,
                    "reports/summary",
                    "ask",
                    url=registration.local_url,
                    agent="agent-a",
                ),
                _rule(
                    world.tenant_id,
                    None,
                    "reports/summary",
                    "deny",
                    url=registration.local_url,
                    agent="agent-b",
                ),
            ]
        )
    expected = PersonalTools(
        ("agent-a", "agent-b"), frozenset({"summary"}), frozenset({"summary"}), frozenset()
    )
    reversed_order = await personal_read(agents=(second, first))
    assert reversed_order is not None and reversed_order.denied == {"summary"}, (
        "reversed order keeps the second qualifying agent's denial"
    )
    assert reversed_order == expected, "an ask and a denial both survive"
    assert await personal_read(agents=(first, second, first.model_copy())) == expected, (
        "agreeing copies count once"
    )


async def test_personal_policy_uses_the_registered_local_server_address(
    world: World, committing_sessionmaker: Sessions, personal_read
) -> None:
    registration = personal_read.keywords["registration"]
    personal_url = f"https://host.example/personal/discord/mcp-identity/{FACTS.guild_id}/reports"
    agent = ma_agent(id="agent-a", name="reader", tenant_id=world.tenant_id)
    async with committing_sessionmaker.begin() as session:
        for key, url in (
            ("attached-as/summary", registration.local_url),
            ("reports/totals", registration.upstream_url),
            ("reports/item-a", personal_url),
            ("attached-as/item-outside-catalogue", registration.local_url),
        ):
            session.add(_rule(world.tenant_id, None, key, "deny", url=url, agent="agent-a"))
    listed = await personal_read(agents=(agent,))
    assert listed is not None and listed.denied == {"summary"}, (
        "only the registered local URL identifies the server"
    )
    direct = await personal_read(
        agents=(agent,), tool="item-outside-catalogue", arguments={"limit": 1}
    )
    assert direct is not None and direct.denied == {"summary", "item-outside-catalogue"}, (
        "direct calls also check the requested name"
    )


async def test_personal_policy_keeps_restrictions_outside_the_document_attachments(
    world: World, committing_sessionmaker: Sessions, personal_read
) -> None:
    registration = personal_read.keywords["registration"]
    calculation = personal_read.keywords["calculation"]
    assert calculation.found.spaces == ("north", "south"), "both Spaces are reachable"
    assert tuple(
        name
        for name, space in spaces.spaces_of(calculation.facts["policy"]).items()
        if "reports" in space.mcp_servers
    ) == ("north",), "only north attaches the receiver"
    async with committing_sessionmaker.begin() as session:
        south = named_space_id(world.tenant_id, "south")
        session.add(
            _rule(world.tenant_id, south, "reports/totals", "deny", url=registration.local_url)
        )
    found = await personal_read(
        agents=(ma_agent(id="agent-a", name="reader", tenant_id=world.tenant_id),)
    )
    assert found is not None and found.denied == {"totals"}, (
        "the other reachable Space still narrows access"
    )


async def test_personal_policy_honors_operator_rules_with_safety_off(
    world: World, committing_sessionmaker: Sessions, personal_read
) -> None:
    from daimon.core.personal_tools import PersonalTools

    agent = ma_agent(id="agent-a", name="reader", tenant_id=world.tenant_id)
    kinds = {"reports": "write", "reports/summary": "read"}
    writes = frozenset({"totals", "submit", "review", "item-a", "item-b", "item-c"})
    exact = ToolSafetyPolicy(enabled=False, denied=("reports/item-c",), effects=kinds)
    assert await personal_read(agents=(agent,), safety=exact) == PersonalTools(
        ("agent-a",), frozenset({"item-c"}), frozenset(), writes
    ), "a specific read override wins and an operator denial still holds"

    registration = personal_read.keywords["registration"]
    async with committing_sessionmaker.begin() as session:
        north = named_space_id(world.tenant_id, "north")
        session.add_all(
            [
                _rule(world.tenant_id, north, "reports/*", "deny", url=registration.local_url),
                _rule(
                    world.tenant_id, north, "reports/summary", "allow", url=registration.local_url
                ),
            ]
        )
    assert await personal_read(agents=(agent,), safety=exact) == PersonalTools(
        ("agent-a",),
        frozenset({"summary", "totals", "submit", "review", "item-a", "item-b", "item-c"}),
        frozenset(),
        writes,
    ), "an exact allow cannot cancel a Space's wildcard denial"


async def test_personal_policy_distinguishes_empty_from_unreadable(
    world: World, personal_read
) -> None:
    from daimon.core.personal_tools import PersonalToolsUnreadable

    agent = ma_agent(id="agent-a", name="reader", tenant_id=world.tenant_id)
    hidden = ma_agent(id="agent-b", name="other", tenant_id=world.tenant_id)
    assert await personal_read(agents=()) is None, "a successful empty list has no agent"
    for update in (
        {"id": " "},
        {"name": " other"},
        {"version": True},
        {"metadata": None},
        {"metadata": {MA_METADATA_KEY_TENANT: "different"}},
        {"metadata": {**hidden.metadata, MA_METADATA_KEY_NAME: ""}},
        {"metadata": {**hidden.metadata, "item": 5}},
        {"archived_at": NOW},
    ):
        with pytest.raises(PersonalToolsUnreadable):
            await personal_read(agents=(agent, hidden.model_copy(update=update)))
    for field in ("id", "name", "version", "metadata"):
        missing = hidden.model_copy()
        missing.model_fields_set.remove(field)
        with pytest.raises(PersonalToolsUnreadable):
            await personal_read(agents=(agent, missing))
    for update in (
        {"id": "agent-a"},
        {"version": 2},
        {"metadata": {**agent.metadata, "item": "a"}},
    ):
        conflict = hidden if "id" in update else agent
        with pytest.raises(PersonalToolsUnreadable):
            await personal_read(agents=(agent, conflict.model_copy(update=update)))

    def fail_rule_read(connection, cursor, statement, parameters, context, executemany):
        if "FROM agent_tool_rules" in statement:
            raise DBAPIError(None, None, RuntimeError("tool rules unavailable"), False)

    (session,) = personal_read.args
    connection = (await session.connection()).sync_connection
    event.listen(connection, "before_cursor_execute", fail_rule_read)
    try:
        with pytest.raises(DBAPIError, match="tool rules unavailable"):
            await personal_read(agents=(agent,))
    finally:
        event.remove(connection, "before_cursor_execute", fail_rule_read)
