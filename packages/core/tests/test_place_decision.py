"""`decide_operation`, the one Spaces decision for one operation: four states.

Off and Report only cost one bounded read of the switch and decide nothing. On, every fact
is read in one read-only REPEATABLE READ transaction of the decision's own, so a caller's
factory bound to its open connection keeps its transaction as it was. A failed read is
`Unreadable` and never Off; a place not known for now is `Unplaced` and never a refusal
that stays. A decision is an ordinary frozen value. `daimon.core.spaces` itself is tested
on its own, and where each caller's place comes from in `test_call_place.py`.
"""

from __future__ import annotations

import asyncio
import dataclasses
import pickle
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import AsyncExitStack, contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar, cast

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
from daimon.core.call_place import CallPlace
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
    decide_operation,
    rule_for,
)
from daimon.core.space_access import NoRoom, Place, Spaces, Standing, resolve_place
from daimon.core.spaces import WORKSPACE, from_yaml_spaces
from daimon.core.stores import audience_facts, tenants
from daimon.core.stores import discord_raw_facts as raw_facts
from daimon.core.stores.access_policy import policy_revision, set_access_policy
from daimon.core.stores.spaces import named_space_id, put_named_spaces, workspace_space_id
from daimon.core.tool_safety import DAIMON_SERVER_NAME, RENAMED_DAIMON_TOOLS
from daimon.testing.db import DatabasePreflight, build_test_engine
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import event, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
)
from sqlalchemy.pool import NullPool
from structlog.testing import capture_logs

from .stores.test_discord_raw_facts import FACTS, GENERAL, SMALL

NOW = datetime(2026, 12, 12, 18, 0, tzinfo=UTC)
ASKER = "730000000000000001"
OUTSIDER = "730000000000000009"
TOOLS = "https://tools.example.com/mcp"
AGENT = "agent_a"
OPERATION = Operation(AGENT, "tools", TOOLS, "delete")
#: Short enough that no test waits out the real limit; how much later than it a caller may
#: return (scheduling); how long a slow connection takes to close.
LIMIT = 0.4
NOISE = 0.1
SLOW_CLEANUP = 0.5
GRACE = 0.3

Sessions = async_sessionmaker[AsyncSession]


@contextmanager
def statements(engine: AsyncEngine) -> Iterator[list[str]]:
    """Every statement sent on `engine`'s connections while the block runs."""
    seen: list[str] = []

    def record(_conn: Any, _cursor: Any, statement: str, *_: Any) -> None:
        seen.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", record)
    try:
        yield seen
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", record)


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


async def _name_spaces(session: AsyncSession, tenant_id: uuid.UUID) -> None:
    """Spaces `north` (the team role, pinned to `GENERAL`) and `south` (another role)."""
    part = from_yaml_spaces(
        {
            "north": {"member_roles": ["710000000000000001"], "rooms": [GENERAL]},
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
    assert len(seen) == 3 and seen[0].startswith("SET LOCAL statement_timeout"), seen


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

    found = await _decide(committing_sessionmaker, world.turn)

    assert snapshot_seen == [("repeatable read", "on")]
    assert isinstance(found, Placed), found
    assert (found.classification, found.room_claim) == ("space", "team")
    assert [s.name for s in found.spaces] == [WORKSPACE]
    assert found.spaces[0].settings is Unknown.NOT_COLLECTED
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
    again: the decision is Off, decided on nothing it read before. (The limit is long so a
    busy machine does not make the read fail; it is never waited out.)"""
    monkeypatch.setattr(place_decision, "SWITCH_READ_LIMIT", 5.0)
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
    switch's table and can watch who waits for it."""
    engine = build_test_engine(db_preflight.url, db_schema, poolclass=NullPool)
    try:
        async with AsyncSession(engine) as session, session.begin():
            yield session
    finally:
        await engine.dispose()


async def _lock(locker: AsyncSession) -> None:
    await locker.execute(text(f"LOCK TABLE {FeatureValue.__tablename__} IN ACCESS EXCLUSIVE MODE"))


class _Slow(asyncpg.Connection):  # pyright: ignore[reportUntypedBaseClass]
    """A connection whose close waits first, as a graceful close to a slow server can; with
    `late` set, the answer to the switch read's first statement comes that many seconds late."""

    late: ClassVar[list[float]] = []

    async def prepare(self, query: str, *args: Any, **kwargs: Any) -> Any:
        if self.late and "statement_timeout" in query:
            await asyncio.sleep(self.late.pop())
        return await super().prepare(query, *args, **kwargs)

    async def close(self, *, timeout: float | None = None) -> None:
        await asyncio.sleep(SLOW_CLEANUP)
        await super().close(timeout=timeout)


def _reads() -> set[asyncio.Task[None]]:
    return {r.task for r in place_decision._READS}  # pyright: ignore[reportPrivateUsage]


async def _settled() -> None:
    """Every read the caller stopped waiting for has ended by itself, and none of them
    raised: a read's failures are its caller's or logged, never left to the loop."""
    reads = _reads()
    if reads:
        await asyncio.wait(reads, timeout=5)
    assert not _reads(), "a read never ended"
    assert [t.exception() for t in reads if not t.cancelled() and t.exception()] == []


@pytest.mark.parametrize(
    "held",
    [
        "full pool",
        "slow checkout, blocked statement, slow cleanup",
        # The statement is still out when the limit passes; it is answered after that.
        "late answer, slow cleanup",
    ],
)
async def test_the_caller_waits_no_longer_than_the_limit_and_the_next_read_recovers(
    world: World,
    db_preflight: DatabasePreflight,
    db_schema: str,
    locker: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    held: str,
) -> None:
    """Whatever the checkout, a statement or the connection's cleanup takes, the caller has
    `Unreadable` within the limit, never the pool's own 30 s timeout. The read's own cleanup
    may end after that, and closes every connection it opened. The same engine then reads."""
    monkeypatch.setattr(place_decision, "SWITCH_READ_LIMIT", LIMIT)
    monkeypatch.setattr(_Slow, "late", [LIMIT * 2] if held.startswith("late") else [])
    opened: list[_Slow] = []
    if held == "full pool":
        engine = build_test_engine(db_preflight.url, db_schema, pool_size=1, max_overflow=0)
    else:
        engine = build_test_engine(db_preflight.url, db_schema, poolclass=NullPool)
        # Most of the limit: the database is still told to give up on the blocked statement
        # before the caller's limit, on what is left once the connection is in hand.
        checkout = LIMIT * 3 / 4 if "slow checkout" in held else 0

        async def slow(*args: Any, **kwargs: Any) -> object:
            await asyncio.sleep(checkout)
            opened.append(await asyncpg.connect(*args, connection_class=_Slow, **kwargs))
            return opened[-1]

        _connecting(engine, slow)
    if "blocked" in held:
        await _lock(locker)
    sessions = async_sessionmaker(engine)
    try:
        async with AsyncExitStack() as stack:
            if held == "full pool":
                await stack.enter_async_context(engine.connect())
            started = time.monotonic()
            with capture_logs() as logs:
                found = await _decide(sessions, world.turn)
            elapsed = time.monotonic() - started
        await locker.rollback()
        assert found == Unreadable(world.turn, OPERATION, "switch", retryable=True)
        assert elapsed < LIMIT + NOISE, elapsed
        if "blocked" in held:
            failed = [
                e["error_type"] for e in logs if e["event"] == "place_decision.switch_unreadable"
            ]
            assert failed == ["DBAPIError"], "the database gave up first, not the caller"
        await _settled()
        assert all(c.is_closed() for c in opened), "the read closed what it opened"
        assert await _decide(sessions, world.turn) == Off(world.turn, OPERATION)
        await _settled()
    finally:
        await engine.dispose()


class _Relay:
    """A TCP relay in front of the database that stops answering, as a network does when it
    breaks, once a client sends `cut`, until `going` is set again. Stopped, it holds every
    connection open and forwards nothing, a driver's request to cancel a statement too."""

    def __init__(self, upstream: tuple[str, int], cut: bytes) -> None:
        self.upstream = upstream
        self.cut: bytes | None = cut
        self.going = asyncio.Event()
        self.going.set()
        self.pipes: set[asyncio.Task[None]] = set()

    async def __aenter__(self) -> tuple[str, int]:
        self.server = await asyncio.start_server(self._client, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[:2]

    async def __aexit__(self, *_: object) -> None:
        self.going.set()
        self.server.close()
        for pipe in self.pipes:
            pipe.cancel()
        await asyncio.gather(*self.pipes, return_exceptions=True)

    async def _client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await self.going.wait()
        up_reader, up_writer = await asyncio.open_connection(*self.upstream)
        for source, sink, watch in ((reader, up_writer, True), (up_reader, writer, False)):
            pipe = asyncio.create_task(self._pipe(source, sink, watch))
            self.pipes.add(pipe)
            pipe.add_done_callback(self.pipes.discard)

    async def _pipe(
        self, source: asyncio.StreamReader, sink: asyncio.StreamWriter, watch: bool
    ) -> None:
        try:
            while data := await source.read(65536):
                if watch and self.cut is not None and self.cut in data:
                    self.cut = None
                    self.going.clear()
                await self.going.wait()
                sink.write(data)
                await sink.drain()
        except OSError:
            pass
        finally:
            sink.close()


@pytest.mark.parametrize("ended_by", ["the read itself", "shutdown"])
async def test_a_read_the_database_stops_answering_frees_its_connection_and_nothing_is_left(
    world: World,
    db_preflight: DatabasePreflight,
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
    ended_by: str,
) -> None:
    """The network breaks with the read's first statement on the wire, and nothing gets
    through, a request to cancel it neither. The caller has `Unreadable` within the limit.
    The read is ended without waiting on the database, past the grace or at shutdown: the
    pool's only connection is free again and no read is left. Once the network is back, the
    next read recovers."""
    monkeypatch.setattr(place_decision, "SWITCH_READ_LIMIT", LIMIT)
    monkeypatch.setattr(place_decision, "SWITCH_READ_GRACE", GRACE, raising=False)
    url = make_url(db_preflight.url)
    relay = _Relay((url.host or "", url.port or 5432), b"statement_timeout")
    engine = build_test_engine(
        db_preflight.url, db_schema, pool_size=1, max_overflow=0, pool_pre_ping=True
    )
    async with relay as (host, port):

        def through(_dialect: Any, _record: Any, _args: Any, params: dict[str, Any]) -> None:
            params.update(host=host, port=port)

        event.listen(engine.sync_engine, "do_connect", through)
        sessions = async_sessionmaker(engine)
        try:
            async with engine.connect() as warm:  # the pool's one connection, open and idle
                await warm.execute(text("SELECT 1"))
            started = time.monotonic()
            found = await _decide(sessions, world.turn)
            elapsed = time.monotonic() - started
            assert found == Unreadable(world.turn, OPERATION, "switch", retryable=True)
            assert elapsed < LIMIT + NOISE, elapsed
            if ended_by == "shutdown":
                await place_decision.end_switch_reads()
                assert time.monotonic() - started < LIMIT + NOISE * 2, "shutdown waited"
            else:
                await asyncio.sleep(GRACE)
                async with asyncio.timeout(NOISE * 3):
                    while _reads():
                        await asyncio.sleep(0.01)
            assert not _reads(), "a read is left"
            assert engine.pool.checkedout() == 0, "the read still holds the pool's connection"
            relay.going.set()
            assert await _decide(sessions, world.turn) == Off(world.turn, OPERATION)
        finally:
            relay.going.set()
            await _settled()
            await engine.dispose()


async def test_a_failed_cleanup_after_the_answer_is_logged_and_never_raised(
    world: World, committing_sessionmaker: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The read's session fails as it closes, after the switch was read: the caller has its
    answer, and the failure is logged by its type."""
    close = AsyncSession.close

    async def failing(self: AsyncSession) -> None:
        await close(self)
        raise OSError("the connection went away as it was handed back")

    monkeypatch.setattr(AsyncSession, "close", failing)
    with capture_logs() as logs:
        found = await _decide(committing_sessionmaker, world.turn)
        await _settled()
    monkeypatch.undo()
    assert found == Off(world.turn, OPERATION)
    assert [e.get("error_type") for e in logs if e["event"].startswith("place_decision.")] == [
        "OSError"
    ]


async def test_a_failed_switch_read_leaves_the_caller_s_open_write_to_commit(
    world: World,
    committing_sessionmaker: Sessions,
    db_session: AsyncSession,
    db_session_factory: Sessions,
    locker: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The caller's factory is bound to its own open transaction, which holds a write not yet
    committed. The switch's table is locked and its first statement is slow, so the read's
    time runs out during its second: the decision is `Unreadable`, and the caller's
    transaction is untouched. It writes again and commits both; the next read recovers."""
    monkeypatch.setattr(place_decision, "SWITCH_READ_LIMIT", LIMIT)
    first = await make_tenant(db_session)
    read_tenant = tenants.get_tenant

    async def slow_tenant(session: AsyncSession, tenant_id: uuid.UUID) -> Any:
        await asyncio.sleep(LIMIT / 2)
        return await read_tenant(session, tenant_id)

    monkeypatch.setattr(tenants, "get_tenant", slow_tenant)
    await _lock(locker)
    with statements(cast("AsyncEngine", committing_sessionmaker.kw["bind"])) as seen:
        found = await _decide(db_session_factory, world.turn)
    await locker.rollback()
    assert found == Unreadable(world.turn, OPERATION, "switch", retryable=True)
    assert any(FeatureValue.__tablename__ in statement for statement in seen), "it was blocked"

    second = await make_tenant(db_session)
    await db_session.commit()
    async with committing_sessionmaker() as s:
        kept = await s.scalars(select(Tenant.id).where(Tenant.id.in_([first.id, second.id])))
        assert set(kept) == {first.id, second.id}
    monkeypatch.undo()
    assert await _decide(db_session_factory, world.turn) == Off(world.turn, OPERATION)
    await _settled()


async def test_a_caller_cancelled_mid_read_is_cancelled_and_the_next_read_recovers(
    world: World,
    committing_sessionmaker: Sessions,
    locker: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling the caller is not a failed read: it is never swallowed into a decision.
    The limit is long so the read is still waiting when the test cancels it; it is never
    waited out."""
    monkeypatch.setattr(place_decision, "SWITCH_READ_LIMIT", 30.0)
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


async def test_a_decision_is_an_ordinary_frozen_value_holding_nothing_to_resolve_from(
    world: World, committing_sessionmaker: Sessions
) -> None:
    """Frozen and slotted, made of tuples, strings, numbers and enums: no mapping, list,
    set, `Place`, `Spaces` or `Standing`. Copies and pickles are equal values; that is all
    they are (what a made one can do is tested where the claim is signed)."""
    await _on(
        committing_sessionmaker, world,
        _rule(world.tenant_id, world.workspace, "tools/delete", "deny"),
    )  # fmt: skip
    found = await _decide(committing_sessionmaker, world.turn)
    nowhere = await _decide(committing_sessionmaker, CallPlace.unknown(world.tenant_id))
    assert isinstance(found, Placed) and isinstance(nowhere, Unplaced), (found, nowhere)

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
