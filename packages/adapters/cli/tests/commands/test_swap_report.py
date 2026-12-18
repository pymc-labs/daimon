"""A server swap accounts for saved permissions before proposing changes."""

from __future__ import annotations

import asyncio
import re
import uuid
from collections import Counter
from collections.abc import AsyncIterable, AsyncIterator
from dataclasses import dataclass, replace
from typing import cast

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.cli.commands.cutover.names import parse_table
from daimon.adapters.cli.commands.cutover.swap_report import (
    Case,
    IncompleteSwapRead,
    Runtime,
    SwapReport,
    read_swap_report,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.mcp_server_url import same_mcp_url
from daimon.core.session_snapshot import session_mcp_servers
from daimon.core.space_access import (
    NoRoom,
    Place,
    Room,
    Standing,
    load_spaces,
    rule_sources,
    server_matches,
    server_rules,
)
from daimon.core.spaces import WORKSPACE, from_yaml_spaces
from daimon.core.stores import agent_tool_rules as store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.selfhosted_resources import SelfHostedAgents, list_live_agent_facts
from daimon.core.stores.spaces import (
    RuleRow,
    named_space_id,
    put_named_spaces,
    rule_rows,
    workspace_space_id,
)
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    ResolvedAgentToolRule,
    ToolCall,
    ToolSafetyPolicy,
    ToolVerdict,
    daimon_endpoint,
    decide_tool_call,
    stricter_agent_tool_rule,
    trusted_servers_for,
)
from daimon.core.turn.approvals import RuleRead, agent_rule_lookup, resolve_bound_rule
from daimon.core.turn.unattended_capabilities import protected_tools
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
POLICY = ToolSafetyPolicy(enabled=True, agent_rules=True)
CONFIRMED_TOOLS = frozenset({"delete_post"})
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
    public_url: str = UNRELATED
    reserved_url: str | None = SOURCE
    second_source: bool = False
    second_reserved_url: str | None = None
    second_destination: str = DESTINATION
    named_space: bool = False
    moved_owner: bool = False
    unclaimed: bool = False
    policy: ToolSafetyPolicy = POLICY


CLEARED_CURRENT_NAME = World(
    (Saved("daimon-mcp/fly_list_files", "allow"), Saved("daimon-mcp/compute_list_files", None)),
    placed=True,
    public_url=SOURCE,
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
RESERVED_WILDCARD = World(
    (
        Saved("daimon-mcp/*", "deny"),
        Saved("daimon-mcp/create_thread", "allow"),
        Saved("destination/post_note", "allow", DESTINATION),
    ),
    public_url=SOURCE,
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
                *(
                    [{"type": "url", "name": DAIMON_SERVER_NAME, "url": world.second_reserved_url}]
                    if world.second_reserved_url is not None
                    else []
                ),
            ],
        ),
    )


def session_urls(
    agent: BetaManagedAgentsAgent, public_url: str, policy: ToolSafetyPolicy
) -> dict[str, str]:
    return {
        server.name: server.url
        for server in session_mcp_servers(
            agent,
            frozenset(),
            tool_safety=policy,
            public_url=public_url,
            confirmed_tools=CONFIRMED_TOOLS,
        )
    }


def runtime_for(
    public_url: str, policy: ToolSafetyPolicy, agents: tuple[BetaManagedAgentsAgent, ...]
) -> Runtime:
    trusted = {
        agent.id: trusted_servers_for(public_url, session_urls(agent, public_url, policy))
        for agent in agents
    }
    unattended = CONFIRMED_TOOLS | protected_tools(policy)

    def verdict(case: Case, rule: ResolvedAgentToolRule | None, attended: bool) -> ToolVerdict:
        return decide_tool_call(
            policy,
            case.call,
            attended=attended,
            trusted_servers=trusted[case.agent_id],
            annotations=None,
            confirmed_tools=CONFIRMED_TOOLS if attended else unattended,
            agent_rule=rule,
            owner_tools=frozenset(),
            routine_approved=False,
        )

    return Runtime(public_url, verdict)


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
    saved_names = {row.key.partition("/")[0] for row in world.rows}
    saved_tools = {row.key.partition("/")[2] for row in world.rows}
    tools = (
        saved_tools
        | {old for olds in ROUTES.values() for old in olds}
        | {
            "post_note",
            "show_files",
            "compute_list_files",
            "same_note",
        }
    )
    observations: dict[ObservedCall, ResolvedAgentToolRule | None] = {}
    also = daimon_endpoint(world.public_url)
    for agent in agents:
        urls = {entry.name: entry.url for entry in agent.mcp_servers}
        effective = session_urls(agent, world.public_url, world.policy)
        aliases = urls.keys() | also.keys() | saved_names | {"destination"}
        keys = sorted((alias, tool) for alias in aliases for tool in tools)
        rooms = (None, *sorted({r.room for r in world.rows if r.room}), "unmentioned-room")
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
            for server, tool in keys:
                observations[ObservedCall(agent.id, room, f"{server}/{tool}")] = (
                    await lookup(ToolCall(tool_use_id="call", server_name=server, tool_name=tool))
                    if server in effective
                    else None
                )
            if "create_thread" in saved_tools:
                for arguments in ((), (("new_thread", True),)):
                    observations[
                        ObservedCall(agent.id, room, "daimon-mcp/post", arguments=arguments)
                    ] = (
                        await lookup(
                            ToolCall(
                                tool_use_id="call",
                                server_name="daimon-mcp",
                                tool_name="post",
                                input=dict(arguments),
                            )
                        )
                        if DAIMON_SERVER_NAME in effective
                        else None
                    )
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
                    for url in set(effective.values())
                }
                for server, tool in keys:
                    observations[
                        ObservedCall(
                            agent.id, room, f"{server}/{tool}", True, outside, standing=names
                        )
                    ] = by_address.get(effective.get(server, ""), {}).get(tool)
                if "create_thread" in saved_tools:
                    for arguments in ((), (("new_thread", True),)):
                        observations[
                            ObservedCall(
                                agent.id, room, "daimon-mcp/post", True, outside, arguments, names
                            )
                        ] = by_address.get(effective.get("daimon-mcp", ""), {}).get("post")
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

        runtime = runtime_for(world.public_url, world.policy, agents)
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
        await apply_and_check(session, tenant, world, agents, report, before, saved, runtime, named)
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
    "default_would_allow": World((Saved("source/send_note", "allow", scope="chat_and_routines"),)),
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
    "planned_inserts_share_a_space_key": World(
        (Saved("source/send_note", "deny"), Saved("source-alias/push_note", "deny", agent="space")),
        placed=True,
    ),
    "attachment_resurrects_allow": World(
        (
            Saved("source/erase_note", "ask"),
            Saved("destination/post_note", "allow", DESTINATION),
        ),
        destination=None,
    ),
    "runtime_converging_rules": World(
        (Saved("source/send_note", "allow"), Saved("daimon-mcp/create_thread", "deny")),
        destination=None,
        public_url=SOURCE,
    ),
    "shared_rule_through_runtime_alias": World(
        (
            Saved("source/send_note", "deny"),
            Saved("destination/post_note", "deny", DESTINATION),
        ),
        placed=True,
        public_url=SOURCE,
        second_reserved_url=UNRELATED,
        second_destination=UNRELATED,
    ),
    "reserved_endpoint_redirected_away_from_source": World(
        (Saved("daimon-mcp/create_thread", "allow"),),
        destination=None,
        public_url=UNRELATED,
        reserved_url=SOURCE,
    ),
    "reserved_endpoint_redirected_to_source": World(
        (Saved("daimon-mcp/create_thread", "deny"),),
        reserved_url=UNRELATED,
        public_url=SOURCE,
    ),
    "redirected_allow_converges_with_live_deny": World(
        (Saved("daimon-mcp/create_thread", "allow"), Saved("source/send_note", "deny")),
        destination=None,
        public_url=UNRELATED,
        reserved_url=SOURCE,
    ),
    "known_reserved_wildcard": RESERVED_WILDCARD,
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
    "current_name_without_explicit_rename": World(
        (Saved("daimon-mcp/fly_list_files", "deny"),), public_url=SOURCE
    ),
    "room_denial_reaches_the_other_agents_source_alias": World(
        (Saved("source-alias/push_note", "deny", room="room-one"),),
        placed=True,
        second_source=True,
    ),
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
        public_url=draw(st.sampled_from((SOURCE, SOURCE + "/", UNRELATED, UNRELATED + "/"))),
        reserved_url=draw(
            st.sampled_from((SOURCE, SOURCE + "/", UNRELATED, UNRELATED + "/", None))
        ),
        second_source=draw(st.booleans()),
    )


@pytest.mark.fresh_schema
@settings(suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(world=swap_worlds())
async def test_swap_preserves_product_answers(
    db_session: AsyncSession, migrated_rules: None, world: World
) -> None:
    """Compare real reads before and after the writer over generated, migrated workspaces."""
    await check_swap(db_session, world)


# This table describes the tool names chosen by the generated fixture.
ROUTES = {
    "post_note": ("send_note", "push_note", "create_thread"),
    "same_note": ("same_note",),
    "show_files": ("compute_list_files",),
}


def observed_call(case: Case) -> ObservedCall:
    place = case.place
    return ObservedCall(
        case.agent_id,
        case.room,
        case.key,
        place is not None,
        place.outside_room if place is not None else False,
        case.arguments,
        place.standing.spaces if place and place.standing else (WORKSPACE,),
    )


async def assert_source_evidence(
    session: AsyncSession,
    tenant: uuid.UUID,
    world: World,
    agents: tuple[BetaManagedAgentsAgent, ...],
    report: SwapReport,
    before: dict[ObservedCall, ResolvedAgentToolRule | None],
    saved: list[store.StoredAgentToolRule],
) -> None:
    spaces = await load_spaces(session, tenant)
    also = daimon_endpoint(world.public_url)
    bindings = {a.id: {s.name: s.url for s in a.mcp_servers} for a in agents}
    effective = {a.id: session_urls(a, world.public_url, world.policy) for a in agents}
    for case, answer in dict.fromkeys(
        pair
        for move in report.moves + report.occupied
        for evidence in move.cases
        for pair in evidence.sources
    ):
        address = effective[case.agent_id][case.call.server_name]
        assert same_mcp_url(address, SOURCE)
        assert answer.address is not None and same_mcp_url(answer.address, address)
        assert answer.rule == before[observed_call(case)]
        if case.place is None:

            async def read_key(
                key: str, url: str, room: str | None, agent_id: str = case.agent_id
            ) -> RuleRead[store.StoredAgentToolRule]:
                matches = store.call_matches(
                    saved,
                    tenant_id=tenant,
                    agent_id=agent_id,
                    tool_key=key,
                    server_url=url,
                    channel_id=room,
                )
                return store.resolve_call(matches), matches

            _, matches = await resolve_bound_rule(
                case.call,
                read_key,
                server_urls=bindings[case.agent_id],
                channel_id=case.room,
                also_urls=also,
            )
        else:
            rules = await rule_rows(
                session,
                tenant_id=tenant,
                spaces=rule_sources(case.place, spaces),
                agent=case.agent_id,
            )
            matching_rules = {
                row
                for tool, row in server_matches(case.place, spaces, rules=rules, server_url=address)
                if tool == case.call.tool_name
            }
            matches = tuple(
                r
                for r in saved
                if (r.space_id is not None or r.agent_id == case.agent_id)
                and RuleRow(r.space_id, r.tool_key, r.server_url, r.channel_id, r.rule, r.scope)
                in matching_rules
            )
        assert {identity(row) for row in answer.matches} == {identity(row) for row in matches}


async def apply_and_check(
    session: AsyncSession,
    tenant: uuid.UUID,
    world: World,
    agents: tuple[BetaManagedAgentsAgent, ...],
    report: SwapReport,
    before: dict[ObservedCall, ResolvedAgentToolRule | None],
    saved: list[store.StoredAgentToolRule],
    runtime: Runtime,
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
    if named == "planned_inserts_share_a_space_key":
        assert not inserts
        assert [(move.tool_key, move.reason) for move in report.occupied] == [
            (
                "destination/post_note",
                "More than one proposed insert would occupy the destination key.",
            ),
            (
                "destination/post_note",
                "More than one proposed insert would occupy the destination key.",
            ),
        ]
    if named == "attachment_resurrects_allow":
        assert not inserts and report.attachment_collisions[0].existing_url is None
    if named == "runtime_converging_rules":
        (target,) = inserts
        assert (target.tool_key, target.rule) == (
            "destination/post_note",
            ResolvedAgentToolRule(rule="deny"),
        )
        (move,) = report.moves
        assert {(r.tool_key, r.revision) for r in move.sources} == {
            ("source/send_note", 1),
            ("daimon-mcp/create_thread", 1),
        }
    if named == "reserved_endpoint_redirected_to_source":
        (target,) = inserts
        assert (target.tool_key, target.rule) == (
            "destination/post_note",
            ResolvedAgentToolRule(rule="deny"),
        )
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
    if named in {"shared_rule_has_a_blocked_caller", "shared_rule_through_runtime_alias"}:
        assert not inserts
        (collision,) = report.occupied
        assert not collision.already_at_destination
        assert collision.reason and collision.target is None
        assert {case.case.agent_id for case in collision.cases} == {"agent-one", "agent-two"}
        if named == "shared_rule_through_runtime_alias":
            assert {
                case.key.split("/", 1)[0]
                for evidence in collision.cases
                for case, _ in evidence.sources
                if case.agent_id == "agent-two"
            } == {DAIMON_SERVER_NAME}
    if named in {
        "reserved_endpoint_redirected_away_from_source",
        "redirected_allow_converges_with_live_deny",
    }:
        assert before[ObservedCall("agent-one", None, "daimon-mcp/create_thread")] == (
            ResolvedAgentToolRule(rule="allow")
        )
        if named == "reserved_endpoint_redirected_away_from_source":
            assert not inserts
        else:
            (target,) = inserts
            assert (target.tool_key, target.rule) == (
                "destination/post_note",
                ResolvedAgentToolRule(rule="deny"),
            )
            (move,) = report.moves
            assert [(r.tool_key, r.revision) for r in move.sources] == [("source/send_note", 1)]
        (foreign,) = report.occupied
        assert [(r.tool_key, r.revision) for r in foreign.sources] == [
            ("daimon-mcp/create_thread", 1)
        ]
        assert foreign.reason == "This rule matches a call that reaches another server."
        assert not foreign.already_at_destination and foreign.target is None
    if named == "known_reserved_wildcard":
        assert before[ObservedCall("agent-one", None, "daimon-mcp/create_thread")] == (
            ResolvedAgentToolRule(rule="deny")
        )
        assert before[ObservedCall("agent-one", None, "destination/post_note")] == (
            ResolvedAgentToolRule(rule="allow")
        )
        assert not inserts
        (collision,) = [
            item for item in report.occupied if item.tool_key == "destination/post_note"
        ]
        assert not any(move.already_at_destination for move in report.moves + report.occupied)
        assert {case.required.rule for case in collision.cases} == {"deny"}
    if named == "current_name_without_explicit_rename":
        (target,) = inserts
        assert (target.tool_key, target.rule.rule) == ("destination/compute_list_files", "deny")
        assert not report.unmapped
    if named == "room_denial_reaches_the_other_agents_source_alias":
        (target,) = inserts
        assert (target.tool_key, target.channel_id, target.rule.rule) == (
            "destination/post_note",
            "room-one",
            "deny",
        )
        assert before[ObservedCall("agent-two", "room-one", "source/push_note", True)] == (
            ResolvedAgentToolRule(rule="deny")
        )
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

    await assert_source_evidence(session, tenant, world, agents, report, before, saved)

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

    also = daimon_endpoint(world.public_url)
    bindings = {a.id: {s.name: s.url for s in a.mcp_servers} for a in agents}
    source_aliases = {
        agent: {
            name
            for name, url in (urls | also).items()
            if name in urls and same_mcp_url(url, SOURCE)
        }
        for agent, urls in bindings.items()
    }
    current = {a.id: session_urls(a, world.public_url, world.policy) for a in agents}
    blocked_agents = {collision.agent_id for collision in report.attachment_collisions}
    new_binding = next(s for s in AGENT.mcp_servers if s.name == "destination")
    post_agents = tuple(
        agent.model_copy(update={"mcp_servers": [*agent.mcp_servers, new_binding]})
        if source_aliases[agent.id]
        and "destination" not in bindings[agent.id]
        and agent.id not in blocked_agents
        else agent
        for agent in agents
    )
    post_bindings = {a.id: session_urls(a, world.public_url, world.policy) for a in post_agents}
    after = await observe_product(session, tenant, post_agents, world)
    routes = (
        {"compute_list_files": ("compute_list_files",)}
        if named == "current_name_without_explicit_rename"
        else ROUTES
    )
    saved_tools = {
        row.key.partition("/")[2]
        for row in world.rows
        if row.rule is not None and same_mcp_url(row.url, SOURCE)
    }
    if "fly_list_files" in saved_tools:
        saved_tools.add("compute_list_files")
    compared = {
        observed_call(evidence.case)
        for move in (*report.moves, *report.occupied)
        for evidence in move.cases
    }
    unresolved = {
        observed_call(evidence.case)
        for move in report.occupied
        if move.reason
        for evidence in move.cases
    }
    required_answers: dict[ObservedCall, ResolvedAgentToolRule | None] = {}
    for call, actual in after.items():
        previous = before[call]
        server, _, tool = call.key.partition("/")
        address = current[call.agent].get(server)
        was_destination = address is not None and same_mcp_url(address, DESTINATION)
        now = post_bindings[call.agent].get(server)
        is_destination = now is not None and same_mcp_url(now, DESTINATION)
        mapped = server == "destination" or (call.placed and is_destination)
        source_answers = (
            [
                rule
                for alias in source_aliases[call.agent]
                for old in routes.get(tool, ())
                if old in saved_tools
                and (rule := before[replace(call, key=f"{alias}/{old}", arguments=())]) is not None
            ]
            if mapped
            else []
        )
        required = previous
        if source_answers and not was_destination:
            required = None
        for source in source_answers:
            required = stricter_agent_tool_rule(required, source)
        if source_answers:
            required_answers[call] = required
            assert call in compared, call
            if not is_destination or actual != required:
                assert call in unresolved or (
                    call.agent in blocked_agents and not is_destination
                ), call
        if actual == previous:
            continue
        assert mapped and is_destination, call
        assert actual == required
        if actual is not None and actual.rule == "allow":
            assert any(answer.rule == "allow" for answer in source_answers)
            if previous is None and was_destination:
                case = Case(call.agent, call.room, None, call.key, call.arguments)
                for attended in (True, False):
                    expected = runtime.verdict(case, None, attended).outcome
                    observed = runtime.verdict(case, actual, attended).outcome
                    assert observed != "allow" or expected == "allow"

    for move in (*report.moves, *report.occupied):
        if move.target is not None:
            assert move.cases and move.rule == move.target.rule
        for evidence in move.cases:
            lookup = observed_call(evidence.case)
            assert evidence.destination.rule == before[lookup]
            assert evidence.projected.rule == after[lookup]
            assert evidence.required == required_answers[lookup]
            if move.already_at_destination:
                server = lookup.key.partition("/")[0]
                assert same_mcp_url(current[lookup.agent][server], DESTINATION)
                assert before[lookup] == evidence.required
            if move.target is not None:
                assert after[lookup] == evidence.required


async def _report(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    *,
    agents: AsyncIterable[BetaManagedAgentsAgent] | None = None,
    public_url: str = UNRELATED,
    first_agent: BetaManagedAgentsAgent = AGENT,
) -> SwapReport:
    inventory = (
        first_agent.model_copy(update={"metadata": tenant_metadata(tenant_id, first_agent.name)}),
        ma_agent(
            id="agent-two", name="Second", version=7, metadata=tenant_metadata(tenant_id, "Second")
        ),
    )

    async def agent_stream() -> AsyncIterator[BetaManagedAgentsAgent]:
        for agent in inventory:
            yield agent

    return await read_swap_report(
        session,
        tenant_id=tenant_id,
        agents=agent_stream() if agents is None else agents,
        source_url=SOURCE,
        destination_name="destination",
        destination_url=DESTINATION,
        destination_tools=DESTINATION_TOOLS,
        names=NAMES,
        runtime=runtime_for(public_url, POLICY, inventory),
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


@pytest.mark.parametrize("defect", ["absent-runtime", "empty-endpoint", "missing-verdict-provider"])
async def test_report_refuses_missing_context_before_reading_agents_or_sql(
    db_engine: AsyncEngine, defect: str
) -> None:
    valid = runtime_for(UNRELATED, POLICY, (AGENT,))
    runtime = {
        "absent-runtime": None,
        "empty-endpoint": replace(valid, public_url=""),
        "missing-verdict-provider": replace(valid, verdict=None),
    }[defect]
    consumed = False

    async def agent_stream() -> AsyncIterator[BetaManagedAgentsAgent]:
        nonlocal consumed
        consumed = True
        yield AGENT

    inputs = {
        "tenant_id": uuid.uuid4(),
        "agents": agent_stream(),
        "source_url": SOURCE,
        "destination_name": "destination",
        "destination_url": DESTINATION,
        "destination_tools": DESTINATION_TOOLS,
        "names": NAMES,
    }
    with statements(db_engine) as sent:
        async with AsyncSession(db_engine) as caller:
            with pytest.raises(IncompleteSwapRead) as caught:
                await read_swap_report(caller, **inputs, runtime=cast(Runtime, runtime))
            assert str(caught.value) == (
                "Run this report with the deployment's tool server address and permission settings."
            )
            if defect == "absent-runtime":
                with pytest.raises(TypeError, match="required keyword-only argument: 'runtime'"):
                    await read_swap_report(caller, **inputs)
            assert not caller.in_transaction()
    assert not consumed
    assert not sent


@pytest.mark.parametrize(
    ("defect", "reason"),
    [
        ("untagged", "invalid workspace identity"),
        ("other-workspace", "invalid workspace identity"),
        ("archived", "invalid workspace identity"),
        ("missing-id", "invalid workspace identity"),
        ("duplicate-id", "same agent twice"),
    ],
)
async def test_report_refuses_an_agent_without_the_requested_workspace_identity(
    db_session: AsyncSession, defect: str, reason: str
) -> None:
    workspace = (await make_tenant(db_session)).id
    await db_session.commit()

    async def agent_stream() -> AsyncIterator[BetaManagedAgentsAgent]:
        agent = AGENT.model_copy(update={"metadata": tenant_metadata(workspace, AGENT.name)})
        if defect == "duplicate-id":
            yield agent
        updates = {
            "untagged": {"metadata": {}},
            "other-workspace": {"metadata": tenant_metadata(uuid.uuid4(), AGENT.name)},
            "archived": {"archived_at": agent.created_at},
            "missing-id": {"id": ""},
        }
        yield agent.model_copy(update=updates.get(defect, {}))

    with pytest.raises(IncompleteSwapRead, match=reason):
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
            runtime=runtime_for(UNRELATED, POLICY, (first,)),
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
    agent = ma_agent(
        id=AGENT.id,
        name=AGENT.name,
        version=AGENT.version,
        mcp_servers=[
            {"type": "url", "name": server.name, "url": server.url} for server in AGENT.mcp_servers
        ]
        + [{"type": "url", "name": DAIMON_SERVER_NAME, "url": SOURCE}],
    )
    with statements(connection.engine) as sent:
        first = await _report(db_session, workspace.id, public_url=SOURCE, first_agent=agent)
        second = await _report(db_session, workspace.id, public_url=SOURCE, first_agent=agent)

    assert first == second, "the same saved state gives the same report on a second read"
    assert_read_only(sent)
    assert first.tenant_id == workspace.id, "the report identifies its workspace"
    assert [(a.id, a.revision, a.source_names, a.destination_names) for a in first.agents] == [
        ("agent-one", 3, ("daimon-mcp", "source"), ("destination",)),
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
    }
    (held_clear,) = [item for item in first.occupied if item.tool_key == "destination/show_files"]
    assert [(row.tool_key, row.rule, row.revision) for row in held_clear.existing] == [
        ("destination/show_files", None, 1)
    ]
    assert [
        (identity(item.source), item.requested_tool, item.guidance) for item in first.unmapped
    ] == [
        (("agent-one", None, "source/erase_note", 1), None, "Remove notes by hand."),
        (("agent-one", None, "source/unknown_note", 1), "unknown_note", ""),
        (("agent-one", None, "source/move_note", 1), "save_note", ""),
    ]
    assert list(map(identity, first.cleared)) == [("agent-one", None, "source/cleared_note", 1)]
    assert set(map(identity, first.inactive)) == {
        ("agent-one", None, "source-alias/push_note", 1),
        ("agent-one", None, "daimon-mcp/fly_list_files", 1),
    }
