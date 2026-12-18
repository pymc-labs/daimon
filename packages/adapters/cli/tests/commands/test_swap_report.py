"""A server swap accounts for saved permissions before proposing changes."""

from __future__ import annotations

import asyncio
import re
import uuid
from collections import Counter
from collections.abc import AsyncIterable, AsyncIterator
from dataclasses import dataclass, replace

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.cli.commands.cutover.names import parse_table
from daimon.adapters.cli.commands.cutover.swap_report import (
    IncompleteSwapRead,
    Runtime,
    SwapReport,
    read_swap_report,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.mcp_server_url import same_mcp_url
from daimon.core.space_access import (
    NoRoom,
    Place,
    Room,
    Standing,
    load_spaces,
    rule_sources,
    server_rules,
)
from daimon.core.spaces import WORKSPACE, from_yaml_spaces
from daimon.core.stores import agent_tool_rules as store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.selfhosted_resources import SelfHostedAgents, list_live_agent_facts
from daimon.core.stores.spaces import (
    named_space_id,
    put_named_spaces,
    rule_rows,
    workspace_space_id,
)
from daimon.core.tool_safety import (
    ResolvedAgentToolRule,
    ToolCall,
    ToolSafetyPolicy,
    daimon_endpoint,
    decide_tool_call,
    stricter_agent_tool_rule,
)
from daimon.core.turn.approvals import agent_rule_lookup
from daimon.testing.db import statements
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import tenant_metadata
from daimon.testing.migrations import load_migration
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from mux.contracts.ids import ModelRef, Scope
from mux.contracts.resources import AgentSpec, MCPConnection
from mux.testing.drivers.anthropic.ma_models import ma_agent
from pydantic import ValidationError
from sqlalchemy import Connection, event, inspect, text
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

SOURCE = "https://source.example/mcp"
DESTINATION = "https://destination.example/mcp"
UNRELATED = "https://unrelated.example/mcp"
PINNED_ROOM = "1300000000000000041"
NAMES = parse_table(
    {
        "servers": {"source": "Use the destination server."},
        "renames": {
            "send_note": "post_note",
            "push_note": "post_note",
            "move_note": "save_note",
            "create_thread": "post_note",
            "compute_list_files": "show_files",
        },
        "gone": {"erase_note": "Remove notes by hand."},
        "after_server": [],
    }
)
DESTINATION_TOOLS = frozenset({"post_note", "same_note", "show_files"})
AGENT = ma_agent(
    id="agent-one",
    name="First",
    version=3,
    mcp_servers=[
        {"type": "url", "name": "source", "url": SOURCE},
        {"type": "url", "name": "destination", "url": DESTINATION},
    ],
)


@dataclass(frozen=True)
class Saved:
    key: str
    rule: store.Rule | None
    url: str = SOURCE
    room: str | None = None
    agent: str = "agent-one"
    scope: store.Scope = "chat"
    revision: int = 1


@dataclass(frozen=True)
class World:
    rows: tuple[Saved, ...]
    source: str | None = SOURCE
    destination: str | None = DESTINATION
    placed: bool = False
    public_url: str | None = None
    reserved_url: str | None = SOURCE
    second_source: bool = False
    second_destination: str = DESTINATION
    named_space: bool = False
    moved_owner: bool = False
    unclaimed: bool = False
    policy: ToolSafetyPolicy | None = None


CLEARED_CURRENT_NAME = World(
    (Saved("daimon-mcp/fly_list_files", "allow"), Saved("daimon-mcp/compute_list_files", None)),
    placed=True,
)
OCCUPIED_OTHER_ENDPOINT = World(
    (
        Saved("source/send_note", "allow"),
        Saved("destination/post_note", "deny", UNRELATED, revision=2),
    )
)
SAVED_DESTINATION_HAS_SLASH = World(
    (Saved("source/send_note", "deny"), Saved("destination/post_note", "deny", DESTINATION + "/"))
)
DETACHED_SOURCE_ALLOW = World((Saved("source/send_note", "allow"),), source=None)
ATTACHED_DESTINATION_HAS_SLASH = World(
    (Saved("source/send_note", "deny"), Saved("destination/post_note", "deny", DESTINATION)),
    destination=DESTINATION + "/",
)
SPACE_DENY_ROOM_ALLOW = World(
    (
        Saved("source/send_note", "deny"),
        Saved("source/send_note", "allow", room="room-one"),
        Saved("destination/post_note", "allow", DESTINATION),
    ),
    placed=True,
)
OCCUPIED_ALLOW_ALIAS_DENY = World(
    (
        Saved("source/send_note", "ask"),
        Saved("destination/post_note", "allow", DESTINATION, revision=2),
        Saved("destination-alias/post_note", "deny", DESTINATION, revision=3),
    ),
    placed=True,
)


@pytest.fixture
async def migrated_rules(db_session: AsyncSession) -> None:
    schema = await db_session.scalar(text("SELECT quote_ident(current_schema())"))
    connection = await db_session.connection()
    migration = load_migration("spaces_stage_a")

    def install(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            migration.install_triggers(schema)

    await connection.run_sync(install)


def world_agents(world: World, tenant: uuid.UUID) -> tuple[BetaManagedAgentsAgent, ...]:
    bindings = [
        ("source", world.source),
        ("source-alias", world.source),
        ("destination", world.destination),
        ("destination-alias", world.destination),
        ("daimon-mcp", world.reserved_url),
    ]
    return (
        ma_agent(
            id="agent-one",
            name="First",
            version=3,
            metadata=tenant_metadata(tenant, "First"),
            mcp_servers=[
                {"type": "url", "name": name, "url": url} for name, url in bindings if url
            ],
        ),
        ma_agent(
            id="agent-two",
            name="Second",
            version=7,
            metadata=tenant_metadata(tenant, "Second"),
            mcp_servers=[
                {"type": "url", "name": "destination", "url": world.second_destination},
                *(
                    [{"type": "url", "name": "source", "url": SOURCE}]
                    if world.second_source
                    else []
                ),
            ],
        ),
    )


async def seed_world(session: AsyncSession, world: World) -> uuid.UUID:
    tenant = (await make_tenant(session)).id

    async def map_agent() -> None:
        await session.execute(
            text(
                "INSERT INTO space_agents (tenant_id, agent_uuid, ma_agent_id, agent_name, space_id)"
                " VALUES (:tenant, :agent, 'agent-one', 'First', :space)"
            ),
            {"tenant": tenant, "agent": uuid.uuid4(), "space": workspace_space_id(tenant)},
        )

    if world.placed and not world.unclaimed:
        await map_agent()
    if world.named_space:
        policy = from_yaml_spaces(
            {"project": {"member_roles": ["730000000000000002"], "rooms": [PINNED_ROOM]}}
        )
        await set_access_policy(
            session, tenant_id=tenant, policy=TenantAccessPolicy.model_validate(policy)
        )
        await put_named_spaces(session, tenant_id=tenant, rooms={"project": (PINNED_ROOM,)})
        await session.execute(
            text(
                "INSERT INTO feature_values (tenant_id, tier, key, value, surface)"
                " VALUES (:tenant, 'workspace', 'spaces', 'on', 'cli')"
            ),
            {"tenant": tenant},
        )
    stand_ins = {
        "space": f"space:{workspace_space_id(tenant)}",
        "project": f"space:{named_space_id(tenant, 'project')}",
    }
    for row in world.rows:
        for revision in range(row.revision):
            await store.set_rule(
                session,
                tenant_id=tenant,
                agent_id=stand_ins.get(row.agent, row.agent),
                agent_name="First" if row.agent == "agent-one" else "Second",
                channel_id=row.room,
                tool_key=row.key,
                server_url=row.url,
                rule=row.rule,
                scope=row.scope,
                expected_revision=revision,
                set_by="admin",
                actor=Subject(is_admin=True),
            )
    if world.moved_owner:
        await map_agent()
    return tenant


@dataclass(frozen=True)
class ObservedCall:
    agent: str
    room: str | None
    key: str
    placed: bool = False
    outside: bool = False
    arguments: tuple[tuple[str, str | bool], ...] = ()
    standing: tuple[str, ...] = (WORKSPACE,)


async def observe_product(
    session: AsyncSession,
    tenant: uuid.UUID,
    agents: tuple[BetaManagedAgentsAgent, ...],
    world: World,
) -> dict[ObservedCall, ResolvedAgentToolRule | None]:
    connection = await session.connection()
    factory = async_sessionmaker(connection, join_transaction_mode="create_savepoint")
    spaces = await load_spaces(session, tenant)
    keys = sorted(
        {row.key for row in world.rows}
        | {
            "destination/post_note",
            "destination/show_files",
            "destination/compute_list_files",
            "daimon-mcp/compute_list_files",
            "destination-alias/post_note",
            "destination/same_note",
        }
    )
    observations: dict[ObservedCall, ResolvedAgentToolRule | None] = {}
    also = daimon_endpoint(world.public_url)
    for agent in agents:
        urls = {entry.name: entry.url for entry in agent.mcp_servers}
        rooms = (None, "room-one", "room-two", "unmentioned-room")
        if world.named_space:
            rooms = (*rooms, PINNED_ROOM)
        for room in rooms:
            lookup = agent_rule_lookup(
                factory,
                tenant_id=tenant,
                agent_id=agent.id,
                server_urls=urls,
                channel_id=room,
                also_urls=also,
            )
            for key in keys:
                server, _, tool = key.partition("/")
                observations[ObservedCall(agent.id, room, key)] = await lookup(
                    ToolCall(tool_use_id="call", server_name=server, tool_name=tool)
                )
            if world.public_url is not None:
                for arguments in ((), (("new_thread", True),)):
                    observations[
                        ObservedCall(agent.id, room, "daimon-mcp/post", arguments=arguments)
                    ] = await lookup(
                        ToolCall(
                            tool_use_id="call",
                            server_name="daimon-mcp",
                            tool_name="post",
                            input=dict(arguments),
                        )
                    )
            if not world.placed:
                continue
            views = [((WORKSPACE,), False), ((WORKSPACE,), True)]
            if world.named_space:
                views.extend([(("project",), False), ((WORKSPACE, "project"), False)])
            for names, outside in views:
                place = Place(
                    tenant,
                    "web",
                    Room(room) if room else NoRoom("a routine"),
                    None,
                    standing=Standing(names),
                    outside_room=outside,
                    known=True,
                )
                rows = await rule_rows(
                    session, tenant_id=tenant, spaces=rule_sources(place, spaces), agent=agent.id
                )
                by_address = {
                    url: server_rules(place, spaces, rules=rows, server_url=url)
                    for url in set((urls | also).values())
                }
                for key in keys:
                    server, _, tool = key.partition("/")
                    observations[
                        ObservedCall(agent.id, room, key, True, outside, standing=names)
                    ] = by_address.get((urls | also).get(server, ""), {}).get(tool)
    return observations


def identity(row: store.AgentToolRule) -> tuple[uuid.UUID, str, str | None, str, int]:
    return row.tenant_id, row.agent_id, row.channel_id, row.tool_key, row.revision


def assert_read_only(sent: list[str]) -> None:
    writes = [
        sql
        for sql in sent
        if not sql.lstrip().startswith(
            (
                "SELECT",
                "SET TRANSACTION ",
                "SAVEPOINT ",
                "RELEASE SAVEPOINT ",
                "ROLLBACK TO SAVEPOINT ",
            )
        )
    ]
    assert not writes, writes
    assert not any(
        re.search(
            r"\bFOR\s+(?:(?:NO\s+KEY\s+)?UPDATE|(?:KEY\s+)?SHARE)\b|pg_(?:try_)?advisory", sql, re.I
        )
        for sql in sent
    ), sent


async def check_swap(
    session: AsyncSession,
    world: World,
    named: str = "",
) -> None:
    tenant = await seed_world(session, world)
    await session.commit()
    outer = await session.begin_nested()
    try:
        agents = world_agents(world, tenant)
        before = await observe_product(session, tenant, agents, world)
        connection = await session.connection()

        async def agent_stream() -> AsyncIterator[BetaManagedAgentsAgent]:
            for agent in agents:
                yield agent

        runtime = (
            None
            if named == "unknown_reserved_endpoint"
            else Runtime(
                world.public_url,
                verdict=(
                    (
                        lambda case, rule, attended: decide_tool_call(
                            world.policy, case.call, attended=attended, agent_rule=rule
                        )
                    )
                    if world.policy is not None
                    else None
                ),
            )
        )
        with statements(connection.engine) as sent:
            keeps_current_name = named == "current_name_without_explicit_rename"
            names = NAMES
            if keeps_current_name:
                names = parse_table(NAMES.document() | {"renames": {}})
            report = await read_swap_report(
                session,
                tenant_id=tenant,
                agents=agent_stream(),
                source_url=SOURCE,
                destination_name="destination",
                destination_url=DESTINATION,
                destination_tools=DESTINATION_TOOLS
                | ({"compute_list_files"} if keeps_current_name else set()),
                names=names,
                runtime=runtime,
            )
        assert sent
        assert_read_only(sent)

        if named == "cleared_current_name":
            assert (
                before[ObservedCall("agent-one", None, "daimon-mcp/compute_list_files", True)]
                is None
            )
            assert not report.moves and len(report.cleared) == len(report.inactive) == 1
        if named == "occupied_other_endpoint":
            assert not report.moves
            (collision,) = report.occupied
            assert [(r.tool_key, r.server_url, r.revision) for r in collision.existing] == [
                ("destination/post_note", UNRELATED, 2)
            ]
        if named in {"saved_destination_has_slash", "attached_destination_has_slash"}:
            assert before[ObservedCall("agent-one", None, "destination/post_note")] is None
            assert not any(m.already_at_destination for m in report.moves + report.occupied)
        if named == "detached_source_allow":
            assert before[ObservedCall("agent-one", None, "source/send_note")] is None
            assert not report.moves and len(report.inactive) == 1
        if named == "space_deny_room_allow":
            assert before[ObservedCall("agent-one", "room-one", "source/send_note", True)] == (
                ResolvedAgentToolRule(rule="deny")
            )
            (room_collision,) = [
                m for m in report.moves + report.occupied if any(r.channel_id for r in m.sources)
            ]
            assert room_collision.rule == ResolvedAgentToolRule(rule="allow")
            assert {case.required.rule for case in room_collision.cases} == {"deny"}
            assert not room_collision.already_at_destination
        if named == "occupied_allow_alias_deny":
            assert before[ObservedCall("agent-one", None, "destination/post_note", True)] == (
                ResolvedAgentToolRule(rule="deny")
            )
            assert not report.moves
            (collision,) = report.occupied
            assert [(r.tool_key, r.revision) for r in collision.existing] == [
                ("destination/post_note", 2),
                ("destination-alias/post_note", 3),
            ]

        accounted = [
            *report.cleared,
            *report.inactive,
            *(item.source for item in report.unmapped),
            *(row for move in report.moves + report.occupied for row in move.sources),
        ]
        saved = await store.list_stored_rules(session, tenant_id=tenant)
        assert Counter(map(identity, accounted)) == Counter(
            identity(row) for row in saved if same_mcp_url(row.server_url, SOURCE)
        )
        await apply_and_check(session, tenant, world, agents, report, before, named)
    finally:
        await outer.rollback()
        await session.execute(text("DELETE FROM tenants WHERE id = :tenant"), {"tenant": tenant})
        await session.commit()


WORLDS = {
    "cleared_current_name": CLEARED_CURRENT_NAME,
    "occupied_other_endpoint": OCCUPIED_OTHER_ENDPOINT,
    "saved_destination_has_slash": SAVED_DESTINATION_HAS_SLASH,
    "detached_source_allow": DETACHED_SOURCE_ALLOW,
    "attached_destination_has_slash": ATTACHED_DESTINATION_HAS_SLASH,
    "space_deny_room_allow": SPACE_DENY_ROOM_ALLOW,
    "occupied_allow_alias_deny": OCCUPIED_ALLOW_ALIAS_DENY,
    "transfer_allow": World((Saved("source/send_note", "allow"),), destination=None),
    "transfer_deny": World((Saved("source/send_note", "deny"),)),
    "converging_aliases": World(
        (Saved("source/send_note", "ask"), Saved("source-alias/push_note", "deny"))
    ),
    "already_effective": World(
        (Saved("source/send_note", "ask"), Saved("destination/post_note", "deny", DESTINATION))
    ),
    "default_would_allow": World(
        (Saved("source/send_note", "allow", scope="chat_and_routines"),),
        policy=ToolSafetyPolicy(enabled=True, agent_rules=True),
    ),
    "default_already_allows": World(
        (Saved("source/send_note", "allow"),), policy=ToolSafetyPolicy()
    ),
    "attachment_occupied": World((Saved("source/send_note", "deny"),), destination=UNRELATED),
    "space_key_held_by_stand_in": World(
        (
            Saved("source/send_note", "ask"),
            Saved("destination/post_note", None, DESTINATION, agent="space"),
        ),
        placed=True,
    ),
    "attachment_resurrects_allow": World(
        (
            Saved("source/erase_note", "ask"),
            Saved("destination/post_note", "allow", DESTINATION),
        ),
        destination=None,
    ),
    "known_reserved_endpoint": World(
        (Saved("daimon-mcp/create_thread", "deny"),),
        reserved_url=UNRELATED,
        public_url=SOURCE,
    ),
    "unknown_reserved_endpoint": World(
        (
            Saved("daimon-mcp/*", "deny"),
            Saved("daimon-mcp/create_thread", "allow"),
            Saved("destination/post_note", "allow", DESTINATION),
        ),
        public_url=SOURCE,
    ),
    "known_reserved_wildcard": World(
        (
            Saved("daimon-mcp/*", "deny"),
            Saved("daimon-mcp/create_thread", "allow"),
            Saved("destination/post_note", "allow", DESTINATION),
        ),
        public_url=SOURCE,
    ),
    "space_stand_in_transfer": World(
        (Saved("source/send_note", "deny", agent="space"),), placed=True, second_source=True
    ),
    "room_keeps_stricter_destination": World(
        (
            Saved("source/send_note", "ask"),
            Saved("destination/post_note", "deny", DESTINATION, "room-one"),
        )
    ),
    "occupied_global_keeps_its_rule": World(
        (
            Saved("source/send_note", "ask"),
            Saved("destination/post_note", "deny", DESTINATION, "room-one"),
            Saved("destination/post_note", "ask", DESTINATION),
        )
    ),
    "shared_rule_has_a_blocked_caller": World(
        (
            Saved("source/send_note", "deny"),
            Saved("destination/post_note", "deny", DESTINATION),
        ),
        placed=True,
        second_source=True,
        second_destination=UNRELATED,
    ),
    "current_name_without_explicit_rename": World((Saved("daimon-mcp/fly_list_files", "deny"),)),
    "unclaimed_denials_stay_with_their_owners": World(
        (Saved("source/send_note", "deny"), Saved("source/same_note", "deny", agent="agent-two")),
        placed=True,
        second_source=True,
        unclaimed=True,
    ),
    "unrelated_space_exposure": World((Saved("source/send_note", "deny"),), placed=True),
    "writer_placement_changed": World((Saved("source/send_note", "deny"),), moved_owner=True),
    "overlapping_standings": World(
        (
            Saved("source/send_note", "ask"),
            Saved("source/send_note", "deny", agent="project"),
            Saved("destination/post_note", "allow", DESTINATION),
        ),
        placed=True,
        named_space=True,
        second_source=True,
    ),
    "independent_move_survives": replace(
        SPACE_DENY_ROOM_ALLOW,
        second_source=True,
        rows=(
            *SPACE_DENY_ROOM_ALLOW.rows,
            Saved("source/same_note", "ask", agent="agent-two"),
        ),
    ),
}


@pytest.mark.parametrize("name", WORLDS)
@pytest.mark.fresh_schema
async def test_named_swap_worlds(db_session: AsyncSession, migrated_rules: None, name: str) -> None:
    await check_swap(db_session, WORLDS[name], name)


@st.composite
def swap_worlds(draw: st.DrawFn) -> World:
    combinations = (
        ("source/send_note", None, "agent-one", SOURCE),
        ("source-alias/push_note", "room-one", "agent-one", SOURCE),
        ("source/send_note", "room-two", "agent-two", SOURCE),
        ("destination/post_note", None, "agent-one", DESTINATION),
        ("destination-alias/post_note", "room-one", "agent-one", DESTINATION),
        ("daimon-mcp/fly_list_files", None, "agent-one", SOURCE),
        ("daimon-mcp/compute_list_files", None, "agent-one", SOURCE),
        ("destination/show_files", "room-two", "agent-two", DESTINATION),
    )
    selected = draw(st.lists(st.sampled_from(combinations), min_size=1, max_size=5, unique=True))
    return World(
        tuple(
            Saved(
                key,
                draw(st.sampled_from(("allow", "ask", "deny", None))),
                draw(st.sampled_from((url, url + "/"))),
                room,
                agent,
                draw(st.sampled_from(("chat", "chat_and_routines"))),
            )
            for key, room, agent, url in selected
        ),
        source=draw(st.sampled_from((SOURCE, SOURCE + "/", None))),
        destination=draw(st.sampled_from((DESTINATION, DESTINATION + "/", None))),
        placed=draw(st.booleans()),
        second_source=draw(st.booleans()),
    )


@pytest.mark.fresh_schema
@settings(max_examples=6, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(world=swap_worlds())
async def test_swap_preserves_product_answers(
    db_session: AsyncSession, migrated_rules: None, world: World
) -> None:
    """Compare the report's projection with real product reads after real inserts."""
    await check_swap(db_session, world)


# This table describes the tool names chosen by the generated fixture.
ROUTES = {
    "post_note": ("source/send_note", "source-alias/push_note", "daimon-mcp/create_thread"),
    "same_note": ("source/same_note",),
    "show_files": ("daimon-mcp/compute_list_files",),
    "compute_list_files": ("daimon-mcp/compute_list_files",),
}


async def apply_and_check(
    session: AsyncSession,
    tenant: uuid.UUID,
    world: World,
    agents: tuple[BetaManagedAgentsAgent, ...],
    report: SwapReport,
    before: dict[ObservedCall, ResolvedAgentToolRule | None],
    named: str,
) -> None:
    inserts = [move.target for move in report.moves if move.target is not None]
    if named in {"transfer_allow", "transfer_deny", "converging_aliases", "default_already_allows"}:
        (target,) = inserts
        assert target.rule.rule == (
            "deny" if named in {"transfer_deny", "converging_aliases"} else "allow"
        )
        if named == "converging_aliases":
            assert [r.tool_key for r in report.moves[0].sources] == [
                "source/send_note",
                "source-alias/push_note",
            ]
    if named == "already_effective":
        assert not inserts and report.occupied[0].already_at_destination
    if named == "default_would_allow":
        assert not inserts and report.occupied[0].reason
    if named == "attachment_occupied":
        assert not inserts
        (collision,) = report.attachment_collisions
        assert (collision.server_name, collision.existing_url) == ("destination", UNRELATED)

    if named == "space_key_held_by_stand_in":
        assert not inserts
        (collision,) = report.occupied
        assert [(row.agent_id, row.rule, row.revision) for row in collision.existing] == [
            (f"space:{workspace_space_id(tenant)}", None, 1)
        ]
    if named == "attachment_resurrects_allow":
        assert not inserts and report.attachment_collisions[0].existing_url is None
    if named == "known_reserved_endpoint":
        (target,) = inserts
        assert target.rule == ResolvedAgentToolRule(rule="deny")
        assert any(
            case.key == "daimon-mcp/post"
            and case.arguments == (("new_thread", True),)
            and answer.rule == ResolvedAgentToolRule(rule="deny")
            for evidence in report.moves[0].cases
            for case, answer in evidence.sources
        )
    if named == "space_stand_in_transfer":
        (target,) = inserts
        assert target.agent_id == f"space:{workspace_space_id(tenant)}"
    if named == "room_keeps_stricter_destination":
        (move,) = report.moves
        assert move.rule == ResolvedAgentToolRule(rule="ask")
    if named == "occupied_global_keeps_its_rule":
        (collision,) = report.occupied
        assert collision.already_at_destination
        assert collision.rule == ResolvedAgentToolRule(rule="ask")
        assert {(case.case.room, case.required.rule) for case in collision.cases} == {
            (None, "ask"),
            ("room-one", "deny"),
            ("unmentioned-room", "ask"),
        }
    if named == "shared_rule_has_a_blocked_caller":
        (collision,) = report.occupied
        assert not collision.already_at_destination
        assert collision.reason and collision.target is None
        assert {case.case.agent_id for case in collision.cases} == {"agent-one", "agent-two"}
    if named in {"unknown_reserved_endpoint", "known_reserved_wildcard"}:
        assert before[ObservedCall("agent-one", None, "daimon-mcp/create_thread")] == (
            ResolvedAgentToolRule(rule="deny")
        )
        (collision,) = [
            item for item in report.occupied if item.tool_key == "destination/post_note"
        ]
        assert not collision.already_at_destination
        if named == "unknown_reserved_endpoint":
            assert collision.reason and "address is needed" in collision.reason
        else:
            assert {case.required.rule for case in collision.cases} == {"deny"}
    if named == "current_name_without_explicit_rename":
        (target,) = inserts
        assert (target.tool_key, target.rule.rule) == ("destination/compute_list_files", "deny")
        assert not report.unmapped
    if named == "unclaimed_denials_stay_with_their_owners":
        assert {
            (move.tool_key, source.agent_id, row.agent_id)
            for move in report.moves
            for case in move.cases
            for source, answer in case.sources
            for row in answer.matches
            if source.place is not None
        } == {
            ("destination/post_note", "agent-one", "agent-one"),
            ("destination/same_note", "agent-two", "agent-two"),
        }
    if named in {"unrelated_space_exposure", "writer_placement_changed"}:
        assert not inserts and report.occupied[0].reason
    if named == "overlapping_standings":
        assert before[
            ObservedCall(
                "agent-one", PINNED_ROOM, "source/send_note", True, standing=(WORKSPACE, "project")
            )
        ] == ResolvedAgentToolRule(rule="deny")
        assert any(
            evidence.case.place is not None
            and evidence.case.place.standing is not None
            and evidence.case.place.standing.spaces == (WORKSPACE, "project")
            and evidence.required == ResolvedAgentToolRule(rule="deny")
            for move in report.occupied
            for evidence in move.cases
        )
    if named == "independent_move_survives":
        assert [(t.agent_id, t.tool_key) for t in inserts] == [
            ("agent-two", "destination/same_note")
        ]

    for target in inserts:
        await store.set_rule(
            session,
            tenant_id=tenant,
            agent_id=target.agent_id,
            agent_name=target.agent_name,
            channel_id=target.channel_id,
            tool_key=target.tool_key,
            server_url=target.server_url,
            rule=target.rule.rule,
            scope=target.rule.scope,
            set_by="admin",
            actor=Subject(is_admin=True),
            expected_revision=0,
        )
    await session.flush()
    readback = await store.list_stored_rules(session, tenant_id=tenant)
    for target in inserts:
        (row,) = [
            r
            for r in readback
            if (r.agent_id, r.channel_id, r.tool_key)
            == (target.agent_id, target.channel_id, target.tool_key)
        ]
        assert (row.space_id, row.server_url, row.rule, row.scope, row.revision) == (
            target.space_id,
            target.server_url,
            target.rule.rule,
            target.rule.scope,
            1,
        )

    post_agents = agents
    first_uses_source = world.source is not None or same_mcp_url(
        world.public_url or world.reserved_url or "", SOURCE
    )
    if world.destination is None and first_uses_source and not report.attachment_collisions:
        post_agents = world_agents(replace(world, destination=DESTINATION), tenant)
        # The operator adds one name. An alias detached before the swap stays detached.
        post_agents[0].mcp_servers = [
            s for s in post_agents[0].mcp_servers if s.name != "destination-alias"
        ]
    after = await observe_product(session, tenant, post_agents, world)
    for call, actual in after.items():
        previous = before[call]
        if actual == previous:
            continue
        server, _, tool = call.key.partition("/")
        assert server == "destination" or (server == "destination-alias" and call.placed)
        required = previous
        for key in ROUTES[tool]:
            required = stricter_agent_tool_rule(required, before.get(replace(call, key=key)))
        assert actual == required
        if actual is not None and actual.rule == "allow":
            assert any(
                answer is not None and answer.rule == "allow"
                for key in ROUTES[tool]
                if (answer := before.get(replace(call, key=key))) is not None
            )
            if previous is None and world.destination is not None:
                assert world.policy is not None
                tool_call = ToolCall(tool_use_id="call", server_name=server, tool_name=tool)
                for attended in (True, False):
                    expected = decide_tool_call(world.policy, tool_call, attended=attended).outcome
                    observed = decide_tool_call(
                        world.policy,
                        tool_call,
                        attended=attended,
                        agent_rule=actual,
                    ).outcome
                    assert observed != "allow" or expected == "allow"

    for move in (*report.moves, *report.occupied):
        if move.target is not None:
            assert move.cases and move.rule == move.target.rule
        for evidence in move.cases:
            case = evidence.case
            lookup = ObservedCall(
                case.agent_id,
                case.room,
                case.key,
                case.place is not None,
                case.place.outside_room if case.place is not None else False,
                case.arguments,
                case.place.standing.spaces if case.place and case.place.standing else (WORKSPACE,),
            )
            for source_call, source_answer in evidence.sources:
                source = ObservedCall(
                    source_call.agent_id,
                    source_call.room,
                    source_call.key,
                    source_call.place is not None,
                    source_call.place.outside_room if source_call.place is not None else False,
                    source_call.arguments,
                    source_call.place.standing.spaces
                    if source_call.place and source_call.place.standing
                    else (WORKSPACE,),
                )
                if source in before:
                    assert source_answer.rule == before[source]
            if lookup not in before:
                continue
            assert evidence.destination.rule == before[lookup]
            assert evidence.projected.rule == after[lookup]
            if move.already_at_destination:
                assert before[lookup] == evidence.required
            if move.target is not None:
                assert after[lookup] == evidence.required


async def _agents(tenant: uuid.UUID) -> AsyncIterator[BetaManagedAgentsAgent]:
    yield AGENT.model_copy(update={"metadata": tenant_metadata(tenant, AGENT.name)})
    yield ma_agent(
        id="agent-two", name="Second", version=7, metadata=tenant_metadata(tenant, "Second")
    )


async def _report(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    *,
    agents: AsyncIterable[BetaManagedAgentsAgent] | None = None,
) -> SwapReport:
    return await read_swap_report(
        session,
        tenant_id=tenant_id,
        agents=_agents(tenant_id) if agents is None else agents,
        source_url=SOURCE,
        destination_name="destination",
        destination_url=DESTINATION,
        destination_tools=DESTINATION_TOOLS,
        names=NAMES,
    )


async def _save(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    key: str,
    url: str,
    rule: store.Rule | None,
    *,
    room: str | None = None,
) -> None:
    await store.set_rule(
        session,
        tenant_id=tenant_id,
        agent_id="agent-one",
        agent_name="First",
        channel_id=room,
        tool_key=key,
        server_url=url,
        rule=rule,
        set_by="admin",
        actor=Subject(is_admin=True),
    )


@pytest.mark.parametrize("has_other_tag", [False, True], ids=["untagged", "other-workspace"])
async def test_report_refuses_an_agent_without_the_requested_workspace_identity(
    db_session: AsyncSession, has_other_tag: bool
) -> None:
    workspace = (await make_tenant(db_session)).id
    await db_session.commit()

    async def agent_stream() -> AsyncIterator[BetaManagedAgentsAgent]:
        metadata = tenant_metadata(uuid.uuid4(), AGENT.name) if has_other_tag else {}
        yield AGENT.model_copy(update={"metadata": metadata})

    with pytest.raises(IncompleteSwapRead, match="invalid workspace identity"):
        await _report(db_session, workspace, agents=agent_stream())


@pytest.mark.fresh_schema
async def test_report_leaves_pending_rule_edit_untouched_in_shadow_mode(
    db_session: AsyncSession, migrated_rules: None
) -> None:
    workspace = (await make_tenant(db_session, platform="discord")).id
    await _save(db_session, workspace, "source/send_note", SOURCE, "ask")
    await db_session.execute(
        text(
            "INSERT INTO feature_values (tenant_id, tier, key, value, surface)"
            " VALUES (:tenant, 'workspace', 'audience_hold', 'shadow', 'cli')"
        ),
        {"tenant": workspace},
    )
    await db_session.commit()
    loaded = []
    event.listen(
        db_session.sync_session,
        "loaded_as_persistent",
        lambda _, row: loaded.append(row),
        once=True,
    )
    assert (
        await store.get_rule(
            db_session, tenant_id=workspace, agent_id="agent-one", tool_key="source/send_note"
        )
        is not None
    )
    (pending,) = loaded
    pending.rule = "deny"
    history = inspect(pending).attrs.rule.history
    connection = await db_session.connection()

    with statements(connection.engine) as sent:
        report = await _report(db_session, workspace)

    assert_read_only(sent)
    assert any(sql.startswith("SAVEPOINT ") for sql in sent), "exercise the shadow policy read"
    assert pending in db_session.dirty
    assert inspect(pending).attrs.rule.history == history
    assert [row.rule for row in report.saved_rules] == ["ask"]


@pytest.mark.fresh_schema
async def test_unrelated_workspace_can_commit_while_the_report_reads(
    db_session: AsyncSession, migrated_rules: None
) -> None:
    workspace = (await make_tenant(db_session)).id
    other = (await make_tenant(db_session)).id
    await _save(db_session, workspace, "source/send_note", SOURCE, "ask")
    await db_session.commit()
    await db_session.execute(text("SELECT 1"))
    engine = (await db_session.connection()).engine
    committed = False

    async def commit_other_workspace(_driver: object) -> None:
        async with async_sessionmaker(engine).begin() as writer:
            await _save(writer, other, "source/send_note", SOURCE, "deny")

    def after_read(connection: Connection, _cursor: object, sql: str, *_: object) -> None:
        nonlocal committed
        if not committed and sql.lstrip().startswith("SELECT"):
            committed = True
            adapter = connection.connection.dbapi_connection
            adapter.run_async(
                lambda driver: asyncio.wait_for(commit_other_workspace(driver), timeout=2)
            )

    event.listen(engine.sync_engine, "after_cursor_execute", after_read)
    try:
        report = await _report(db_session, workspace)
    finally:
        event.remove(engine.sync_engine, "after_cursor_execute", after_read)

    assert committed
    assert [(row.tenant_id, row.rule) for row in report.saved_rules] == [(workspace, "ask")]


@pytest.mark.fresh_schema
async def test_second_report_sees_a_rule_edit_committed_after_the_first(
    db_session: AsyncSession, migrated_rules: None
) -> None:
    workspace = (await make_tenant(db_session)).id
    await _save(db_session, workspace, "source/send_note", SOURCE, "ask")
    await db_session.commit()
    engine = (await db_session.connection()).engine
    await db_session.rollback()

    async with async_sessionmaker(engine)() as caller:
        first = await _report(caller, workspace)
        await _save(db_session, workspace, "source/send_note", SOURCE, "deny")
        await db_session.commit()
        second = await _report(caller, workspace)
        assert [(row.rule, row.revision) for row in first.saved_rules] == [("ask", 1)]
        assert [(row.rule, row.revision) for row in second.saved_rules] == [("deny", 2)]
        assert not caller.in_transaction()


@pytest.mark.fresh_schema
@pytest.mark.parametrize(
    ("damage", "cause"),
    [
        ("ALTER TABLE agent_tool_rules DROP COLUMN scope", ProgrammingError),
        (
            "ALTER TABLE agent_tool_rules DROP CONSTRAINT agent_tool_rules_scope_check",
            ValidationError,
        ),
    ],
    ids=["database-error", "invalid-row"],
)
async def test_failed_rule_read_refuses_without_writing(
    db_session: AsyncSession, damage: str, cause: type[Exception]
) -> None:
    workspace = await make_tenant(db_session)
    await _save(db_session, workspace.id, "source/send_note", SOURCE, "allow")
    await db_session.execute(text(damage))
    if cause is ValidationError:
        await db_session.execute(text("UPDATE agent_tool_rules SET scope = 'invalid'"))
    await db_session.commit()

    connection = await db_session.connection()
    assert isinstance(connection, AsyncConnection)
    with statements(connection.engine) as sent, pytest.raises(IncompleteSwapRead) as caught:
        await _report(db_session, workspace.id)

    assert isinstance(caught.value.__cause__, cause)
    assert sent
    assert_read_only(sent)


async def test_failed_final_agent_read_refuses_without_writing(
    db_session: AsyncSession, db_engine: AsyncEngine
) -> None:
    workspace = await make_tenant(db_session)
    await db_session.commit()
    scope = Scope(
        tenant_id=str(workspace.id),
        account_id="operator",
        principal_id="cli",
        authorization_id="cli-deployment-operator",
    )
    await SelfHostedAgents(async_sessionmaker(bind=db_session.bind)).create(
        scope,
        AgentSpec(
            name="First",
            model=ModelRef(provider="selfhosted", id="test-model"),
            mcp_servers=(MCPConnection(name="source", url=SOURCE),),
        ),
        key="first-agent",
    )
    (first,) = await list_live_agent_facts(db_session, tenant_id=workspace.id)
    await store.set_rule(
        db_session,
        tenant_id=workspace.id,
        agent_id=first.id,
        agent_name="First",
        tool_key="source/send_note",
        server_url=SOURCE,
        rule="ask",
        set_by="admin",
        actor=Subject(is_admin=True),
    )
    failure = OSError("the final page could not be read")

    async def broken_pages() -> AsyncIterator[BetaManagedAgentsAgent]:
        yield first
        yield ma_agent(
            id="agent-two", name="Second", metadata=tenant_metadata(workspace.id, "Second")
        )
        raise failure

    with statements(db_engine) as sent, pytest.raises(IncompleteSwapRead) as caught:
        await read_swap_report(
            db_session,
            tenant_id=workspace.id,
            agents=broken_pages(),
            source_url=SOURCE,
            destination_name="destination",
            destination_url=DESTINATION,
            destination_tools=DESTINATION_TOOLS,
            names=NAMES,
        )

    assert caught.value.__cause__ is failure, "a partial walk must preserve the read failure"
    assert_read_only(sent)


@pytest.mark.fresh_schema
async def test_two_entries_account_for_each_rule_and_repeat_without_writes(
    db_session: AsyncSession, migrated_rules: None
) -> None:
    workspace = await make_tenant(db_session)
    saved: tuple[tuple[str, str, store.Rule | None], ...] = (
        ("source/send_note", SOURCE, "deny"),
        ("source-alias/push_note", SOURCE, "allow"),
        ("source/erase_note", SOURCE, "ask"),
        ("source/unknown_note", SOURCE, "allow"),
        ("source/move_note", SOURCE, "deny"),
        ("source/same_note", SOURCE, "ask"),
        ("source/cleared_note", SOURCE, None),
        ("daimon-mcp/fly_list_files", SOURCE, "deny"),
        ("daimon-mcp/compute_list_files", SOURCE, "allow"),
        ("destination-alias/post_note", DESTINATION, "allow"),
        ("destination/same_note", DESTINATION, "deny"),
        ("destination/show_files", DESTINATION, None),
        ("elsewhere/send_note", UNRELATED, "allow"),
    )
    for key, url, rule in saved:
        await _save(db_session, workspace.id, key, url, rule)
    await db_session.commit()

    connection = await db_session.connection()
    with statements(connection.engine) as sent:
        first = await _report(db_session, workspace.id)
        second = await _report(db_session, workspace.id)

    assert first == second, "the same saved state gives the same report on a second read"
    assert_read_only(sent)
    assert first.tenant_id == workspace.id, "the report identifies its workspace"
    assert [(a.id, a.revision, a.source_names, a.destination_names) for a in first.agents] == [
        ("agent-one", 3, ("source",), ("destination",)),
        ("agent-two", 7, (), ()),
    ], "the inventory includes an agent with no relevant server"
    assert len(first.saved_rules) == 13, "destination and unrelated rows stay in the inventory"

    def identity(row: store.StoredAgentToolRule) -> tuple[str, str | None, str, int]:
        return (row.agent_id, row.channel_id, row.tool_key, row.revision)

    (move,) = first.moves
    assert (move.tool_key, move.rule, move.already_at_destination) == (
        "destination/post_note",
        ResolvedAgentToolRule(rule="deny"),
        False,
    )
    assert sorted(identity(row) for row in move.sources) == [
        ("agent-one", None, "source/send_note", 1),
    ]
    assert {
        (
            item.tool_key,
            tuple(map(identity, item.sources)),
            item.rule.rule,
            item.already_at_destination,
        )
        for item in first.occupied
    } == {
        (
            "destination/same_note",
            (("agent-one", None, "source/same_note", 1),),
            "ask",
            True,
        ),
        (
            "destination/show_files",
            (("agent-one", None, "daimon-mcp/compute_list_files", 1),),
            "allow",
            False,
        ),
        (
            "destination/show_files",
            (("agent-one", None, "daimon-mcp/fly_list_files", 1),),
            "deny",
            False,
        ),
    }
    assert [
        (identity(item.source), item.requested_tool, item.guidance) for item in first.unmapped
    ] == [
        (("agent-one", None, "source/erase_note", 1), None, "Remove notes by hand."),
        (("agent-one", None, "source/unknown_note", 1), "unknown_note", ""),
        (("agent-one", None, "source/move_note", 1), "save_note", ""),
    ]
    assert list(map(identity, first.cleared)) == [("agent-one", None, "source/cleared_note", 1)]
    assert list(map(identity, first.inactive)) == [("agent-one", None, "source-alias/push_note", 1)]
