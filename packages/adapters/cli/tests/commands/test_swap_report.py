"""Saved rules are reviewed against the keys the real writer uses, then moved."""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Coroutine
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, cast

import click
import httpx
import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.cli.commands import cutover
from daimon.adapters.cli.commands.cutover.names import parse_table
from daimon.adapters.cli.commands.cutover.swap import (
    _plan_alias,  # pyright: ignore[reportPrivateUsage]
    build_plan,
    render_plan,
)
from daimon.adapters.cli.commands.cutover.swap_report import (
    IncompleteSwapRead,
    Status,
    SwapReport,
    WriteTarget,
    read_swap_report,
)
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.authz import Subject
from daimon.core.config import (
    DoorServer,
    DoorSettings,
    LongJobsSettings,
    Settings,
    SignedIdentityServer,
    load_settings,
)
from daimon.core.defaults.owned import owned_scope
from daimon.core.long_job_models import LongJob
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_personal_servers import visible_mcp_servers
from daimon.core.permissions import SEALED_REFUSAL
from daimon.core.scope import ChannelScopeRef
from daimon.core.space_access import NoRoom, Place, Room, Spaces, Standing, server_rules
from daimon.core.spaces import WORKSPACE
from daimon.core.stores import agent_tool_rules as store
from daimon.core.stores import long_jobs, mux_state
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.agent_mcp_credentials import upsert_credential
from daimon.core.stores.connector_tokens import upsert_connector_token
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.domain import FeatureTarget, TenantRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.mcp_oauth_flows import create_flow, mark_flow_completed
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.stores.spaces import (
    mark_prepared,
    named_space_id,
    put_named_spaces,
    rule_rows,
    workspace_space_id,
)
from daimon.core.tool_safety import (
    ResolvedAgentToolRule,
    ToolSafetyPolicy,
    heal_reserved_server,
    operator_denied_key,
)
from daimon.testing.db import statements
from daimon.testing.factories import make_account, make_routine, make_tenant
from daimon.testing.ma_models import tenant_metadata
from daimon.testing.migrations import load_migration
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from mux.contracts.ids import ChannelRef, ModelRef, Provider, ResourceRef, Revision, ThreadRef
from mux.contracts.resources import Agent, AgentSpec, MCPConnection, ToolSpec
from mux.drivers.openai import Context, SDKTransport
from mux.drivers.openai.agents import agent_body
from mux.state.lease import Slot
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    build_no_retry_anthropic,
    json_body,
    list_response,
    make_fake_ma_handler,
)
from mux.testing.drivers.anthropic.ma_models import ma_agent
from mux.testing.isolated_sdk import build_async_openai
from pydantic import ValidationError
from sqlalchemy import Connection, event, text
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session, attributes
from typer.testing import CliRunner

SOURCE = "https://source.example/mcp"
PUBLIC = "https://deployment.example/mcp"
DESTINATION = "https://deployment.example/mcp-identity/destination"
RECEIVER = "https://receiver.example/mcp"
OTHER = "https://other.example/mcp"
OLD_SERVERS = [
    {"name": name, "url": url, "issuer": "example-issuer", "audience": name}
    for name, url in {"source": SOURCE, "archive": OTHER}.items()
]
"""The old servers as the deployment still registers them during the move."""
ADMIN = Subject(is_admin=True)
NAMES = parse_table(
    {
        "servers": {"source": "Use the destination server."},
        "renames": {
            "send_note": "post_note",
            "push_note": "post_note",
            "move_note": "save_note",
            "compute_list_files": "show_files",
        },
        "gone": {
            "erase_note": "Remove notes by hand.",
            "total_note": "Ask for the new total in person.",
        },
        "off_to": {"total_note": "look_note"},
        "after_server": [],
    }
)
DECLARATIONS = DoorSettings(
    tools=(
        ("look_note", "read"),
        ("post_note", "write"),
        ("confirm_note", "needs_a_person"),
        ("same_note", "write"),
        ("show_files", "read"),
    )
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
    outcomes: tuple[Status, ...]
    writes: tuple[Saved, ...] = ()
    existing: tuple[Saved, ...] = ()
    claim_at: int | None = None
    blockers: tuple[str, ...] = ()


ALLOW_WRITE = World(
    (Saved("source/send_note", "allow"),),
    ("proposed",),
    (Saved("destination/post_note", "allow", DESTINATION),),
)
CLEAR_CURRENT = World(
    (Saved("daimon-mcp/fly_list_files", "deny"), Saved("daimon-mcp/compute_list_files", None)),
    ("superseded", "cleared"),
    claim_at=0,
)
SEND_DENY = Saved("source/send_note", "deny")
SEND_ASK = Saved("source/send_note", "ask")
OCCUPIED_ALLOW = Saved("destination/post_note", "allow", DESTINATION, revision=2)
OCCUPIED_ASK = Saved("destination/post_note", "ask", DESTINATION, revision=2)
OCCUPIED_ASK_NEW = Saved("destination/post_note", "ask", DESTINATION)
OCCUPIED_DENY = Saved("destination/post_note", "deny", DESTINATION)
OCCUPIED_CLEAR = Saved("destination/post_note", None, DESTINATION, revision=4)
OTHER_URL = Saved("destination/post_note", "deny", OTHER, revision=2)
SAVED_SLASH = Saved("destination/post_note", "deny", DESTINATION + "/", revision=3)
STAND_IN_CLEAR = Saved("destination/post_note", None, DESTINATION, agent="space", revision=2)
ALIAS_DENY = Saved("destination-alias/post_note", "deny", DESTINATION, revision=3)
ROOM_TWO = Saved("destination/post_note", "ask", DESTINATION, room="room-two", revision=2)
STAND_IN_DENY = Saved("source-alias/push_note", "deny", agent="space")
INDEPENDENT_ASK = Saved("source/same_note", "ask")
INDEPENDENT_WRITE = Saved("destination/same_note", "ask", DESTINATION)
OWNER_BLOCKER = "A saved rule at that key has a different owner or placement."
ADDRESS_BLOCKER = "A saved rule at that key points to a different address."
PLACEMENT_BLOCKER = "The original owner writes to a different placement."
COMPETING_BLOCKER = "More than one proposed edit needs the same destination key."
WORLDS = {
    "allow_read": World(
        (Saved("source/look_note", "allow", scope="chat_and_routines"),),
        ("proposed",),
        (Saved("destination/look_note", "allow", DESTINATION, scope="chat_and_routines"),),
    ),
    "allow_write": ALLOW_WRITE,
    "allow_needs_person": World(
        (Saved("source/confirm_note", "allow"),),
        ("proposed",),
        (Saved("destination/confirm_note", "allow", DESTINATION),),
    ),
    "allow_and_ask": World(
        (Saved("source/send_note", "allow"), Saved("source-alias/push_note", "ask")),
        ("proposed", "proposed"),
        (OCCUPIED_ASK_NEW,),
    ),
    "allow_and_narrower_allow": World(
        (
            Saved("source/send_note", "allow", scope="chat_and_routines"),
            Saved("source-alias/push_note", "allow"),
        ),
        ("proposed", "proposed"),
        (Saved("destination/post_note", "allow", DESTINATION),),
    ),
    "allow_under_a_stricter_rule": World(
        (Saved("source/send_note", "allow"), OCCUPIED_DENY),
        ("already_saved",),
        existing=(OCCUPIED_DENY,),
    ),
    "operator_denied_allow": ALLOW_WRITE,
    "disabled_allow": ALLOW_WRITE,
    "hidden_allow": ALLOW_WRITE,
    "redirected_allow": World(
        (Saved("daimon-mcp/send_note", "allow"),),
        ("proposed",),
        (Saved("destination/post_note", "allow", DESTINATION),),
    ),
    "detached_deny": World((SEND_DENY,), ("proposed",), (OCCUPIED_DENY,)),
    "converging_aliases": World(
        (SEND_ASK, Saved("source-alias/push_note", "deny")),
        ("proposed", "proposed"),
        (OCCUPIED_DENY,),
    ),
    "occupied_allow": World(
        (SEND_DENY, OCCUPIED_ALLOW),
        ("proposed",),
        (Saved("destination/post_note", "deny", DESTINATION, revision=3),),
        (OCCUPIED_ALLOW,),
    ),
    "occupied_ask": World(
        (SEND_DENY, OCCUPIED_ASK),
        ("proposed",),
        (Saved("destination/post_note", "deny", DESTINATION, revision=3),),
        (OCCUPIED_ASK,),
    ),
    "already_stricter": World(
        (SEND_ASK, OCCUPIED_DENY), ("already_saved",), existing=(OCCUPIED_DENY,)
    ),
    "occupied_clear": World(
        (SEND_ASK, OCCUPIED_CLEAR),
        ("proposed",),
        (Saved("destination/post_note", "ask", DESTINATION, revision=5),),
        (OCCUPIED_CLEAR,),
    ),
    "occupied_other_endpoint": World(
        (SEND_DENY, OTHER_URL), ("blocked",), existing=(OTHER_URL,), blockers=(ADDRESS_BLOCKER,)
    ),
    "saved_destination_has_slash": World(
        (SEND_DENY, SAVED_SLASH), ("blocked",), existing=(SAVED_SLASH,), blockers=(ADDRESS_BLOCKER,)
    ),
    "cleared_current_name": CLEAR_CURRENT,
    "superseded_allowance": World(
        (Saved("daimon-mcp/fly_list_files", "allow"), Saved("daimon-mcp/compute_list_files", None)),
        ("superseded", "cleared"),
    ),
    "superseded_clear": World(
        (Saved("daimon-mcp/fly_list_files", None), Saved("daimon-mcp/compute_list_files", None)),
        ("superseded", "cleared"),
    ),
    "cleared_current_name_at_another_url": World(
        (
            Saved("daimon-mcp/fly_list_files", "deny"),
            Saved("daimon-mcp/compute_list_files", None, OTHER),
        ),
        ("superseded",),
        claim_at=0,
    ),
    "split_supersession": World(
        (
            Saved("daimon-mcp/fly_list_files", "deny"),
            Saved("daimon-mcp/compute_list_files", None, OTHER, agent="space"),
        ),
        ("blocked",),
        claim_at=0,
        blockers=("The agent and Space use different saved names for this rule.",),
    ),
    "room_only": World(
        (Saved("source/send_note", "deny", room="room-one"), ROOM_TWO),
        ("proposed",),
        (Saved("destination/post_note", "deny", DESTINATION, room="room-one"),),
        claim_at=0,
    ),
    "space_stand_in_transfer": World(
        (Saved("source/send_note", "deny", room="room-one", agent="space"),),
        ("proposed",),
        (Saved("destination/post_note", "deny", DESTINATION, room="room-one", agent="space"),),
        claim_at=0,
    ),
    "writer_placement_changed": World(
        (SEND_DENY,), ("blocked",), claim_at=1, blockers=(PLACEMENT_BLOCKER,)
    ),
    "unclaimed_source_placed_destination": World(
        (SEND_DENY, OCCUPIED_DENY),
        ("blocked",),
        existing=(OCCUPIED_DENY,),
        claim_at=1,
        blockers=(OWNER_BLOCKER,),
    ),
    "same_agent_across_placements": World(
        (SEND_DENY, Saved("source-alias/push_note", "deny")),
        ("blocked", "proposed"),
        (OCCUPIED_DENY,),
        claim_at=1,
        blockers=(PLACEMENT_BLOCKER,),
    ),
    "space_key_held_by_stand_in": World(
        (SEND_ASK, STAND_IN_CLEAR),
        ("blocked",),
        existing=(STAND_IN_CLEAR,),
        claim_at=0,
        blockers=(OWNER_BLOCKER,),
    ),
    "planned_inserts_share_a_space_key": World(
        (SEND_DENY, STAND_IN_DENY, INDEPENDENT_ASK),
        ("blocked", "blocked", "proposed"),
        (INDEPENDENT_WRITE,),
        claim_at=0,
        blockers=(COMPETING_BLOCKER, COMPETING_BLOCKER),
    ),
    "occupied_update_with_stand_in": World(
        (SEND_DENY, STAND_IN_DENY, INDEPENDENT_ASK, OCCUPIED_ALLOW),
        ("proposed", "blocked", "proposed"),
        (Saved("destination/post_note", "deny", DESTINATION, revision=3), INDEPENDENT_WRITE),
        (OCCUPIED_ALLOW, OCCUPIED_ALLOW),
        claim_at=0,
        blockers=(OWNER_BLOCKER,),
    ),
    "already_saved_with_stand_in": World(
        (SEND_DENY, STAND_IN_DENY, INDEPENDENT_ASK, OCCUPIED_DENY),
        ("already_saved", "blocked", "proposed"),
        (INDEPENDENT_WRITE,),
        (OCCUPIED_DENY, OCCUPIED_DENY),
        claim_at=0,
        blockers=(OWNER_BLOCKER,),
    ),
    "occupied_allow_alias_deny": World(
        (SEND_ASK, OCCUPIED_ALLOW, ALIAS_DENY),
        ("proposed",),
        (Saved("destination/post_note", "ask", DESTINATION, revision=3),),
        (OCCUPIED_ALLOW, ALIAS_DENY),
        claim_at=0,
    ),
    "placed_rule_with_unclaimed_alias": World(
        (ALIAS_DENY, SEND_ASK),
        ("proposed",),
        (Saved("destination/post_note", "ask", DESTINATION),),
        (ALIAS_DENY,),
        claim_at=1,
    ),
    "attachment_resurrects_allow": World(
        (Saved("source/erase_note", "ask"), Saved("destination/post_note", "allow", DESTINATION)),
        ("unmapped",),
    ),
}


_FUNCTIONS = text(
    "SELECT p.oid::regprocedure::text, pg_get_functiondef(p.oid) FROM pg_proc p"
    " WHERE p.pronamespace = current_schema()::regnamespace AND p.prokind IN ('f', 'p')"
)
_TRIGGERS = text(
    "SELECT quote_ident(g.tgname) || ' ON ' || g.tgrelid::regclass::text FROM pg_trigger g"
    " JOIN pg_class c ON c.oid = g.tgrelid"
    " WHERE c.relnamespace = current_schema()::regnamespace AND NOT g.tgisinternal"
)


@pytest.fixture
async def migrated_rules(db_session: AsyncSession) -> AsyncIterator[None]:
    """The Space triggers production has (`0258_spaces_stage_a`, then the room-pin bodies of
    `0263_named_space_pins_stay`), taken out again afterwards.

    These tests commit, so the triggers are committed too. Left in place they would change
    the schema's shape, and the next ``fresh_schema`` test would rebuild every table (about
    5 s). Teardown drops the triggers and functions the test added and restores any body it
    replaced. Anything it misses still changes the shape, so the next test gets a rebuild.
    """
    functions = dict((await db_session.execute(_FUNCTIONS)).tuples().all())
    triggers = set((await db_session.scalars(_TRIGGERS)).all())
    schema = await db_session.scalar(text("SELECT quote_ident(current_schema())"))
    connection = await db_session.connection()

    def install(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            load_migration("spaces_stage_a").install_triggers(schema)
            load_migration("named_space_pins_stay").upgrade()

    await connection.run_sync(install)
    yield
    await db_session.rollback()
    now = dict((await db_session.execute(_FUNCTIONS)).tuples().all())
    if added := [name for name in now if name not in functions]:
        # CASCADE also drops the triggers that call them.
        await db_session.execute(text(f"DROP FUNCTION {', '.join(added)} CASCADE"))
    for name, body in functions.items():
        if now.get(name) != body:
            await db_session.execute(text(body))
    for trigger in set((await db_session.scalars(_TRIGGERS)).all()) - triggers:
        await db_session.execute(text(f"DROP TRIGGER {trigger}"))
    await db_session.commit()


def _receiver(tenant: TenantRow, *, external_id: str | None = None) -> DoorServer:
    return DoorServer(
        name="destination",
        url=RECEIVER,
        issuer="example-issuer",
        audience="destination",
        workspaces=frozenset({f"{tenant.platform}:{external_id or tenant.external_id}"}),
        door=DECLARATIONS,
        agents=("agent-one", "agent-two"),
        channel_scoped=False,
    )


def _owner(tenant: TenantRow, agent: str) -> str:
    return f"space:{workspace_space_id(tenant.id)}" if agent == "space" else agent


async def _claim(session: AsyncSession, tenant: TenantRow, agent: str = "agent-one") -> None:
    await session.execute(
        text(
            "INSERT INTO space_agents (tenant_id, agent_uuid, ma_agent_id, agent_name, space_id)"
            " VALUES (:tenant, :uuid, :agent, :agent, :space)"
        ),
        {
            "tenant": tenant.id,
            "uuid": uuid.uuid4(),
            "agent": agent,
            "space": workspace_space_id(tenant.id),
        },
    )


async def _save(session: AsyncSession, tenant: TenantRow, row: Saved) -> None:
    for revision in range(row.revision):
        await store.set_rule(
            session,
            tenant_id=tenant.id,
            agent_id=_owner(tenant, row.agent),
            agent_name=row.agent,
            channel_id=row.room,
            tool_key=row.key,
            server_url=row.url,
            rule=row.rule,
            scope=row.scope,
            expected_revision=revision,
            set_by="admin",
            actor=ADMIN,
        )


async def _apply(
    session: AsyncSession, tenant: TenantRow, target: WriteTarget
) -> store.AgentToolRule:
    return await store.set_rule(
        session,
        tenant_id=tenant.id,
        agent_id=target.agent_id,
        agent_name=target.agent_name,
        channel_id=target.channel_id,
        tool_key=target.tool_key,
        server_url=target.server_url,
        rule=target.rule.rule,
        scope=target.rule.scope,
        expected_revision=target.expected_revision,
        set_by="admin",
        actor=ADMIN,
    )


async def _agents(
    tenant: TenantRow, world: str = "", *, destination_binding: str = DESTINATION
) -> AsyncIterator[BetaManagedAgentsAgent]:
    bindings = [("source", SOURCE), ("destination", destination_binding)]
    if world == "detached_deny":
        bindings = [("destination", DESTINATION)]
    if world == "attachment_resurrects_allow":
        bindings = [("source", SOURCE)]
    if world == "redirected_allow":
        bindings = [("daimon-mcp", SOURCE), ("destination", DESTINATION)]
    tools = (
        [
            {
                "type": "mcp_toolset",
                "mcp_server_name": "source",
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
                "configs": [
                    {
                        "name": "send_note",
                        "enabled": False,
                        "permission_policy": {"type": "always_allow"},
                    }
                ],
            }
        ]
        if world == "disabled_allow"
        else []
    )
    agent = ma_agent(
        id="agent-one",
        name="agent-one",
        version=3,
        metadata=tenant_metadata(tenant.id, "agent-one"),
        mcp_servers=[{"type": "url", "name": name, "url": url} for name, url in bindings],
        tools=tools,
    )
    if world == "hidden_allow":
        visible = visible_mcp_servers(agent, frozenset({"source"}))
        assert [server.name for server in visible] == ["destination"]
    if world == "redirected_allow":
        redirected = heal_reserved_server(
            ToolSafetyPolicy(enabled=True),
            [server.model_dump(mode="json") for server in agent.mcp_servers],
            public_url=PUBLIC,
        )
        assert redirected is not None and redirected[0]["url"] == PUBLIC
    yield agent
    yield ma_agent(
        id="agent-two",
        name="agent-two",
        version=7,
        metadata=tenant_metadata(tenant.id, "agent-two"),
    )


async def _report(
    session: AsyncSession,
    tenant: TenantRow,
    *,
    world: str = "",
    agents: AsyncIterable[BetaManagedAgentsAgent] | None = None,
    destination: DoorServer | None = None,
    source_url: str = SOURCE,
) -> SwapReport:
    return await read_swap_report(
        session,
        tenant_id=tenant.id,
        agents=_agents(tenant, world) if agents is None else agents,
        source_url=source_url,
        destination=_receiver(tenant) if destination is None else destination,
        public_url=PUBLIC,
        names=NAMES,
    )


def _edits(report: SwapReport) -> list[WriteTarget]:
    return [move.target for move in report.moves if move.target is not None]


def _saved(row: store.AgentToolRule) -> Saved:
    owner = "space" if row.agent_id.startswith("space:") else row.agent_id
    return Saved(
        row.tool_key, row.rule, row.server_url, row.channel_id, owner, row.scope, row.revision
    )


def assert_read_only(sent: list[str]) -> None:
    assert all(
        sql.lstrip().startswith(
            (
                "SELECT",
                "SET TRANSACTION ",
                "SAVEPOINT ",
                "RELEASE SAVEPOINT ",
                "ROLLBACK TO SAVEPOINT ",
            )
        )
        for sql in sent
    ), sent
    assert not any(
        re.search(
            r"\bFOR\s+(?:(?:NO\s+KEY\s+)?UPDATE|(?:KEY\s+)?SHARE)\b|pg_(?:try_)?advisory", sql, re.I
        )
        for sql in sent
    ), sent


async def _space_rules(
    session: AsyncSession, tenant: TenantRow, url: str, room: str | None
) -> dict[str, ResolvedAgentToolRule]:
    space = workspace_space_id(tenant.id)
    rows = await rule_rows(session, tenant_id=tenant.id, spaces=(space,), agent="agent-one")
    place = Place(
        tenant.id,
        tenant.platform,
        Room(room) if room else NoRoom("operator"),
        None,
        standing=Standing((WORKSPACE,)),
        known=True,
    )
    return server_rules(place, Spaces(workspace=space), rules=rows, server_url=url)


@pytest.mark.fresh_schema
@pytest.mark.parametrize("name", WORLDS)
async def test_named_swap_worlds(
    db_session: AsyncSession, migrated_rules: None, name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = WORLDS[name]
    if name == "operator_denied_allow":
        monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://offline/unused")
        monkeypatch.setenv("DAIMON_TOOL_SAFETY__DENIED", '["source/send_note"]')
        policy = load_settings(_env_file=None).tool_safety
        assert (
            operator_denied_key(policy, server_name="source", tool_name="send_note")
            == "source/send_note"
        )
    tenant = await make_tenant(db_session)
    claim_at = len(world.rows) if world.claim_at is None else world.claim_at
    for row in world.rows[:claim_at]:
        await _save(db_session, tenant, row)
    if world.claim_at is not None:
        await _claim(db_session, tenant)
    for row in world.rows[claim_at:]:
        await _save(db_session, tenant, row)
    await db_session.commit()

    report = await _report(db_session, tenant, world=name)
    assert tuple(map(_saved, report.saved_rules)) == world.rows
    assert tuple(row.status for row in report.outcomes) == world.outcomes
    assert tuple(_saved(row) for move in report.moves for row in move.existing) == world.existing
    assert tuple(row.reason for row in report.outcomes if row.status == "blocked") == world.blockers

    edits = _edits(report)
    assert [(edit.tool_key, edit.channel_id, edit.expected_revision) for edit in edits] == [
        (row.key, row.room, row.revision - 1) for row in world.writes
    ]
    for edit, expected in zip(edits, world.writes, strict=True):
        assert edit.agent_id == _owner(tenant, expected.agent)
        assert edit.space_id == (
            workspace_space_id(tenant.id) if world.claim_at is not None else None
        )
        assert _saved(await _apply(db_session, tenant, edit)) == expected
    await db_session.commit()

    if name == "converging_aliases":
        assert tuple(_saved(row) for row in report.moves[0].sources) == (SEND_ASK, world.rows[1])
    if name in {
        "cleared_current_name",
        "cleared_current_name_at_another_url",
        "split_supersession",
    }:
        agent = await store.get_for_call(
            db_session,
            tenant_id=tenant.id,
            agent_id="agent-one",
            tool_key="daimon-mcp/compute_list_files",
            server_url=SOURCE,
        )
        assert agent == (
            ResolvedAgentToolRule(rule="deny") if name == "split_supersession" else None
        )
        assert await _space_rules(db_session, tenant, SOURCE, None) == {}
    if name == "room_only":
        deny = ResolvedAgentToolRule(rule="deny")
        ask = ResolvedAgentToolRule(rule="ask")
        for room, expected in ((None, None), ("room-one", deny), ("room-two", ask)):
            assert (
                await store.get_for_call(
                    db_session,
                    tenant_id=tenant.id,
                    agent_id="agent-one",
                    tool_key="destination/post_note",
                    server_url=DESTINATION,
                    channel_id=room,
                )
                == expected
            )
            assert await _space_rules(db_session, tenant, DESTINATION, room) == (
                {} if expected is None else {"post_note": expected}
            )
        assert ROOM_TWO in tuple(
            map(_saved, await store.list_stored_rules(db_session, tenant_id=tenant.id))
        )
    if name in {
        "space_stand_in_transfer",
        "occupied_allow_alias_deny",
        "space_key_held_by_stand_in",
    }:
        room = "room-one" if name == "space_stand_in_transfer" else None
        owner = _owner(tenant, "space") if name == "space_stand_in_transfer" else "agent-one"
        expected = {
            "space_stand_in_transfer": ResolvedAgentToolRule(rule="deny"),
            "occupied_allow_alias_deny": ResolvedAgentToolRule(rule="ask"),
            "space_key_held_by_stand_in": None,
        }[name]
        assert (
            await store.get_for_call(
                db_session,
                tenant_id=tenant.id,
                agent_id=owner,
                tool_key="destination/post_note",
                server_url=DESTINATION,
                channel_id=room,
            )
            == expected
        )
        assert await _space_rules(db_session, tenant, DESTINATION, room) == (
            {}
            if name == "space_key_held_by_stand_in"
            else {"post_note": ResolvedAgentToolRule(rule="deny")}
        )


_HYPOTHESIS_PROFILE = settings.default
assert _HYPOTHESIS_PROFILE is not None


@pytest.mark.fresh_schema
# Each example is about a dozen real writes and two reports (~0.12 s): a quarter of the
# profile's examples (25 under `ci`, 500 under `full`) keeps this test near 3 s under `ci`.
@settings(
    max_examples=_HYPOTHESIS_PROFILE.max_examples // 4,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    scope=st.sampled_from(("chat", "chat_and_routines")),
    restriction=st.sampled_from(("ask", "deny")),
    room=st.sampled_from((None, "room-one", "room-two")),
    placed=st.booleans(),
    held_revision=st.integers(min_value=1, max_value=5),
    order=st.permutations(tuple(range(7))),
)
async def test_report_edits_round_trip_through_writer(
    db_session: AsyncSession,
    migrated_rules: None,
    scope: store.Scope,
    restriction: store.Rule,
    room: str | None,
    placed: bool,
    held_revision: int,
    order: list[int],
) -> None:
    """Each edit matches the row saved by the writer, and a second report needs no edits."""
    tenant = await make_tenant(db_session)
    try:
        if placed:
            await _claim(db_session, tenant)
        saved = (
            Saved("source/send_note", restriction, room=room, scope=scope),
            Saved("source/same_note", "deny", room=room),
            Saved("destination/same_note", "allow", DESTINATION, room, revision=held_revision),
            Saved("source/look_note", "ask", room=room),
            Saved("destination/look_note", "deny", DESTINATION, room),
            Saved("source/confirm_note", "allow", room=room, scope=scope),
            Saved("unrelated/same_note", "allow", OTHER, room),
        )
        for index in order:
            await _save(db_session, tenant, saved[index])
        await db_session.commit()
        before = await store.list_stored_rules(db_session, tenant_id=tenant.id)
        connection = await db_session.connection()
        with statements(connection.engine) as sent:
            report = await _report(db_session, tenant)
        assert any("REPEATABLE READ, READ ONLY" in sql for sql in sent)
        assert_read_only(sent)
        assert report.saved_rules == tuple(before)
        assert [outcome.source for outcome in report.outcomes] == [
            row for row in before if row.server_url == SOURCE
        ]
        assert [outcome.status for outcome in report.outcomes].count("already_saved") == 1
        edits = _edits(report)
        assert {edit.expected_revision for edit in edits} == {0, held_revision}
        assert {edit.tool_key: edit.rule.rule for edit in edits} == {
            "destination/post_note": restriction,
            "destination/same_note": "deny",
            "destination/confirm_note": "allow",
        }

        for edit in edits:
            assert edit.space_id == (workspace_space_id(tenant.id) if placed else None)
            assert edit.agent_id == "agent-one"
            assert edit.channel_id == room
            assert edit.server_url == DESTINATION
            await _apply(db_session, tenant, edit)
        await db_session.commit()
        after = await store.list_stored_rules(db_session, tenant_id=tenant.id)
        edited = {edit.tool_key for edit in edits}
        assert [row for row in after if row.tool_key not in edited] == [
            row for row in before if row.tool_key not in edited
        ]
        by_key = {row.tool_key: row for row in after}
        for edit in edits:
            row = by_key[edit.tool_key]
            assert (row.agent_id, row.space_id, row.channel_id, row.server_url) == (
                edit.agent_id,
                edit.space_id,
                edit.channel_id,
                edit.server_url,
            )
            assert (row.rule, row.scope, row.revision) == (
                edit.rule.rule,
                edit.rule.scope,
                edit.expected_revision + 1,
            )
        assert by_key["destination/post_note"].scope == scope
        assert by_key["destination/confirm_note"].scope == scope
        second = await _report(db_session, tenant)
        assert not _edits(second)
        assert [outcome.status for outcome in second.outcomes].count("already_saved") == 4
    finally:
        await db_session.rollback()
        await db_session.execute(
            text("DELETE FROM tenants WHERE id = :tenant"), {"tenant": tenant.id}
        )
        await db_session.commit()


@pytest.mark.fresh_schema
async def test_report_edit_revision_refuses_a_later_destination_change(
    db_session: AsyncSession, migrated_rules: None
) -> None:
    tenant = await make_tenant(db_session)
    await _save(db_session, tenant, SEND_DENY)
    await _save(db_session, tenant, OCCUPIED_ALLOW)
    await db_session.commit()
    (edit,) = _edits(await _report(db_session, tenant))
    assert edit.expected_revision == 2
    await store.set_rule(
        db_session,
        tenant_id=tenant.id,
        agent_id="agent-one",
        agent_name="agent-one",
        tool_key="destination/post_note",
        server_url=DESTINATION,
        rule="ask",
        set_by="admin",
        actor=ADMIN,
        expected_revision=2,
    )
    await db_session.commit()
    with pytest.raises(store.StaleAgentToolRule):
        await _apply(db_session, tenant, edit)
    current = await store.get_rule(
        db_session, tenant_id=tenant.id, agent_id="agent-one", tool_key=edit.tool_key
    )
    assert current is not None
    assert (current.rule, current.revision) == ("ask", 3)


@pytest.mark.fresh_schema
async def test_report_uses_writer_validation_for_a_room_sealed_after_saving(
    db_session: AsyncSession, migrated_rules: None
) -> None:
    tenant = await make_tenant(db_session)
    await _save(db_session, tenant, Saved("source/send_note", "deny", room="sealed"))
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(channel_rules={"sealed": ChannelRule(readers="inside")}),
    )
    await db_session.commit()

    report = await _report(db_session, tenant)
    assert not _edits(report)
    (outcome,) = report.outcomes
    assert (outcome.status, outcome.reason) == ("blocked", SEALED_REFUSAL)


@pytest.mark.parametrize("defect", ["ordinary", "other-workspace"])
async def test_report_requires_a_receiver_for_the_workspace(
    db_session: AsyncSession, defect: str
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    if defect == "ordinary":
        ordinary = SignedIdentityServer(
            name="destination", url=RECEIVER, issuer="example-issuer", audience="destination"
        )
        with pytest.raises(ValueError, match="Choose a configured receiver"):
            await _report(db_session, tenant, destination=cast(DoorServer, ordinary))
    else:
        with pytest.raises(
            IncompleteSwapRead, match="receiver is not configured for this workspace"
        ):
            await _report(db_session, tenant, destination=_receiver(tenant, external_id="other"))


@pytest.mark.parametrize(
    ("defect", "reason"),
    [
        ("untagged", "invalid workspace identity"),
        ("other-workspace", "invalid workspace identity"),
        ("archived", "invalid workspace identity"),
        ("missing-id", "invalid workspace identity"),
        ("duplicate-id", "same agent twice"),
        ("duplicate-binding", "invalid tool server binding"),
        ("blank-binding", "invalid tool server binding"),
    ],
)
async def test_report_refuses_an_invalid_agent_inventory(
    db_session: AsyncSession, defect: str, reason: str
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()

    async def invalid_agents() -> AsyncIterator[BetaManagedAgentsAgent]:
        bindings = {
            "duplicate-binding": [("source", SOURCE), ("source", OTHER)],
            "blank-binding": [("source", "")],
        }
        agent = ma_agent(
            id="agent-one",
            metadata=tenant_metadata(tenant.id, "agent-one"),
            mcp_servers=[
                {"type": "url", "name": name, "url": url} for name, url in bindings.get(defect, [])
            ],
        )
        if defect == "duplicate-id":
            yield agent
        updates: dict[str, dict[str, object]] = {
            "untagged": {"metadata": {}},
            "other-workspace": {"metadata": tenant_metadata(uuid.uuid4(), "agent-one")},
            "archived": {"archived_at": agent.created_at},
            "missing-id": {"id": ""},
        }
        yield agent.model_copy(update=updates.get(defect, {}))

    with pytest.raises(IncompleteSwapRead, match=reason):
        await _report(db_session, tenant, agents=invalid_agents())


async def test_report_requires_distinct_server_addresses(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    with pytest.raises(ValueError, match=r"^Choose two distinct tool server addresses\.$"):
        await _report(db_session, tenant, source_url=DESTINATION + "/")


async def test_failed_final_agent_read_refuses_without_sql(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    await _save(db_session, tenant, SEND_DENY)
    await db_session.commit()
    engine = (await db_session.connection()).engine
    await db_session.rollback()
    failure = OSError("the final page could not be read")

    async def broken_pages() -> AsyncIterator[BetaManagedAgentsAgent]:
        async for agent in _agents(tenant):
            yield agent
        raise failure

    with statements(engine) as sent, pytest.raises(IncompleteSwapRead) as caught:
        await _report(db_session, tenant, agents=broken_pages())

    assert caught.value.__cause__ is failure
    assert not sent


@pytest.mark.fresh_schema
@pytest.mark.parametrize(
    "cause", [ProgrammingError, ValidationError], ids=["database-error", "invalid-row"]
)
async def test_failed_rule_read_refuses_without_writing(
    db_session: AsyncSession, cause: type[Exception]
) -> None:
    check = await db_session.scalar(
        text(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint"
            " WHERE conname = 'agent_tool_rules_scope_check'"
            " AND connamespace = current_schema()::regnamespace"
        )
    )
    tenant = await make_tenant(db_session)
    await _save(db_session, tenant, SEND_DENY)
    if cause is ProgrammingError:
        await db_session.execute(text("ALTER TABLE agent_tool_rules RENAME scope TO gone"))
    else:
        await db_session.execute(
            text("ALTER TABLE agent_tool_rules DROP CONSTRAINT agent_tool_rules_scope_check")
        )
        await db_session.execute(text("UPDATE agent_tool_rules SET scope = 'invalid'"))
    await db_session.commit()

    engine = (await db_session.connection()).engine
    try:
        with statements(engine) as sent, pytest.raises(IncompleteSwapRead) as caught:
            await _report(db_session, tenant)
    finally:
        # Put the table back as it was: a changed shape costs the next test a rebuild.
        await db_session.rollback()
        await db_session.execute(text("DELETE FROM agent_tool_rules"))
        if cause is ProgrammingError:
            await db_session.execute(text("ALTER TABLE agent_tool_rules RENAME gone TO scope"))
        else:
            await db_session.execute(
                text(
                    f"ALTER TABLE agent_tool_rules ADD CONSTRAINT agent_tool_rules_scope_check {check}"
                )
            )
        await db_session.commit()
    assert isinstance(caught.value.__cause__, cause)
    assert sent
    assert_read_only(sent)


@pytest.mark.fresh_schema
async def test_report_does_not_flush_pending_edits_in_shadow_mode(
    db_session: AsyncSession, migrated_rules: None
) -> None:
    tenant = await make_tenant(db_session)
    await _save(db_session, tenant, SEND_ASK)
    await db_session.execute(
        text(
            "INSERT INTO feature_values (tenant_id, tier, key, value, surface)"
            " VALUES (:tenant, 'workspace', 'audience_hold', 'shadow', 'cli')"
        ),
        {"tenant": tenant.id},
    )
    await db_session.commit()
    loaded: list[object] = []

    def remember_rule(_session: Session, row: object) -> None:
        loaded.append(row)

    event.listen(
        db_session.sync_session,
        "loaded_as_persistent",
        remember_rule,
        once=True,
    )
    assert (
        await store.get_rule(
            db_session,
            tenant_id=tenant.id,
            agent_id="agent-one",
            tool_key=SEND_ASK.key,
        )
        is not None
    )
    (pending,) = loaded
    attributes.set_attribute(pending, "rule", "deny")
    history = attributes.get_history(pending, "rule")
    engine = (await db_session.connection()).engine

    with statements(engine) as sent:
        report = await _report(db_session, tenant)

    assert_read_only(sent)
    assert any(sql.startswith("SAVEPOINT ") for sql in sent), "exercise the shadow policy read"
    assert pending in db_session.dirty
    assert attributes.get_history(pending, "rule") == history
    assert [row.rule for row in report.saved_rules] == ["ask"]


@pytest.mark.fresh_schema
async def test_unrelated_workspace_can_commit_while_the_report_reads(
    db_session: AsyncSession, migrated_rules: None
) -> None:
    tenant = await make_tenant(db_session)
    other = await make_tenant(db_session)
    await _save(db_session, tenant, SEND_ASK)
    await db_session.commit()
    engine = (await db_session.connection()).engine
    await db_session.rollback()
    committed = False

    async def commit_other_workspace() -> None:
        async with async_sessionmaker(engine).begin() as writer:
            await _save(writer, other, SEND_DENY)

    def after_read(connection: Connection, _cursor: object, sql: str, *_: object) -> None:
        nonlocal committed
        if not committed and sql.lstrip().startswith("SELECT"):
            committed = True
            raw = connection.connection.dbapi_connection
            assert raw is not None

            async def commit_with_timeout(_driver: object) -> None:
                await asyncio.wait_for(commit_other_workspace(), timeout=2)

            raw.run_async(commit_with_timeout)

    event.listen(engine.sync_engine, "after_cursor_execute", after_read)
    try:
        report = await _report(db_session, tenant)
    finally:
        event.remove(engine.sync_engine, "after_cursor_execute", after_read)

    assert committed
    assert [(row.tenant_id, row.rule) for row in report.saved_rules] == [(tenant.id, "ask")]


@pytest.mark.parametrize(
    ("binding", "destination_names"),
    [(OTHER, ()), (DESTINATION + "/", ("destination",))],
    ids=["different-server", "trailing-slash"],
)
async def test_report_repeats_and_accounts_for_left_rows_and_literal_attachments(
    db_session: AsyncSession, binding: str, destination_names: tuple[str, ...]
) -> None:
    tenant = await make_tenant(db_session)
    rows = (
        SEND_DENY,
        Saved("source/erase_note", "allow"),
        Saved("source/move_note", "ask"),
        Saved("source/cleared_note", None),
        Saved("elsewhere/send_note", "allow", OTHER),
    )
    for row in rows:
        await _save(db_session, tenant, row)
    await db_session.commit()
    engine = (await db_session.connection()).engine
    await db_session.rollback()

    async with async_sessionmaker(engine)() as caller:
        with statements(engine) as sent:
            first = await _report(
                caller, tenant, agents=_agents(tenant, destination_binding=binding)
            )
            repeated = await _report(
                caller, tenant, agents=_agents(tenant, destination_binding=binding)
            )
        assert first == repeated
        assert_read_only(sent)
        assert not caller.in_transaction()
        await store.set_rule(
            db_session,
            tenant_id=tenant.id,
            agent_id="agent-one",
            agent_name="agent-one",
            tool_key="source/send_note",
            server_url=SOURCE,
            rule="ask",
            set_by="admin",
            actor=ADMIN,
            expected_revision=1,
        )
        await db_session.commit()
        changed = await _report(caller, tenant, agents=_agents(tenant, destination_binding=binding))

    assert [_saved(item.source) for item in first.outcomes] == list(rows[:4])
    assert [item.status for item in first.outcomes] == [
        "proposed",
        "unmapped",
        "unmapped",
        "cleared",
    ]
    assert [item.successor.say for item in first.outcomes[1:3]] == [
        "Remove notes by hand.",
        "The new server does not declare this tool.",
    ]
    assert changed.outcomes[0].source.rule == "ask"
    assert changed.outcomes[0].source.revision == 2
    assert [
        (agent.id, agent.revision, agent.source_names, agent.destination_names)
        for agent in first.inventory.agents
    ] == [
        ("agent-one", 3, ("source",), destination_names),
        ("agent-two", 7, (), ()),
    ]
    (collision,) = first.inventory.attachment_collisions
    assert (
        collision.agent_id,
        collision.server_name,
        collision.existing_url,
        collision.requested_url,
    ) == ("agent-one", "destination", binding, DESTINATION)


TOTAL_ONE = "Would move 1 + already saved 0 + left 0 = 1 source rows"
TOTAL_TWO = "Would move 2 + already saved 0 + left 0 = 2 source rows"
TOTAL_LEFT = "Would move 0 + already saved 0 + left 1 = 1 source rows"
TOTAL_SHARED = "Would move 0 + already saved 0 + left 2 = 2 source rows"
FAILED = "Could not complete the swap report."
MISSING_OWNER = "The saved rule owner is not an active workspace agent."
EXCLUDED_OWNER = "The receiver does not list the saved rule owner."
ROOM = "1300000000000000031"
ROOM_WITHOUT_AGENT = "1300000000000000032"
UNSERVED_PINS = {
    str(1300000000000000100 + i): ("agent-two", "missing", "duplicate-agent")[i % 3]
    for i in range(20)
}
ROLE = "1300000000000000021"
CANARY = "sk-live-4eC39HqLyjWDarjtT1zdp7dc"


def _dropped(rule: str, where: str) -> str:
    return (
        f"Agent agent-one (agent-one) blocked. source/send_note is {rule}/chat today and "
        f"destination/post_note would be unrestricted in {where}"
    )


UNSERVED_REACH_CASES = {
    "deny-elsewhere-unserved-room",
    "ask-elsewhere-unserved-room",
    "off-elsewhere-unserved-room",
    "allow-elsewhere-unserved-room",
}

GONE_OFF_NOTE = (
    "agent agent-one room all source/erase_note=deny/chat. "
    "The switched-off setting does not carry over. Remove notes by hand. "
    "Switch off by name any tool on the new server that does the same job."
)

PREVIEWS = {
    "clean": (0, TOTAL_ONE),
    "merge": (1, "Rule agent agent-one room all source/send_note=ask/chat"),
    "same": (0, TOTAL_TWO),
    "scope": (0, "destination/post_note would save ask/chat"),
    "held": (0, "destination/post_note already saved deny/chat"),
    "blocked": (1, ADDRESS_BLOCKER),
    "shared": (1, COMPETING_BLOCKER),
    "gone": (1, "Remove notes by hand."),
    "allow": (0, "destination/post_note would save allow/chat"),
    "gone-off": (0, "toolset source/erase_note False always_ask"),
    "gone-off-carried": (0, "destination/look_note would save deny/chat"),
    "gone-off-default-off": (1, "It could use none of the reads of destination"),
    "gone-off-all-off-by-name": (1, "It could use none of the reads of destination"),
    "gone-on-other-server": (0, "toolset archive/erase_note True always_allow"),
    "off-elsewhere": (1, _dropped("deny", "other rooms in Space north")),
    "off-elsewhere-room": (1, _dropped("deny", f"room {ROOM} in Space north")),
    "deny-elsewhere-room": (1, _dropped("deny", f"room {ROOM} in Space north")),
    "ask-elsewhere-room": (1, _dropped("ask", f"room {ROOM} in Space north")),
    "deny-elsewhere-unserved-room": (1, _dropped("deny", f"room {ROOM} in Space north")),
    "ask-elsewhere-unserved-room": (1, _dropped("ask", f"room {ROOM} in Space north")),
    "off-elsewhere-unserved-room": (1, _dropped("deny", f"room {ROOM} in Space north")),
    "allow-elsewhere-unserved-room": (0, TOTAL_ONE),
    # Someone else answers there, but a hand-off or a routine can still run this agent there.
    "deny-elsewhere-asked": (1, _dropped("deny", "other rooms in Space north")),
    "deny-elsewhere-operator": (0, "operator deny destination/post_note"),
    "no-space": (1, "Agent agent-one (agent-one) v3 blocked. No Space attaches destination"),
    "spare-space": (0, "Space south receiver destination missing"),
    "no-reads": (
        1,
        "Agent agent-one (agent-one) v3 blocked. It could use none of the reads of destination",
    ),
    "one-read": (0, "destination/look_note would save ask/chat"),
    "unserved": (1, "destination serves no one until its entry sets channel_scoped to false"),
    "unregistered-relay": (
        1,
        "blocked. Relay elsewhere keeps destination off this agent. Its entry is channel-scoped or missing",
    ),
    "scoped-relay": (
        1,
        "blocked. Relay elsewhere keeps destination off this agent. Its entry is channel-scoped or missing",
    ),
    "other-relay": (0, "keeps 1 signed relays beside destination"),
    "own-relay": (0, TOTAL_ONE),
    "unattached": (0, TOTAL_ONE),
    "unregistered": (1, "Keep archive in DAIMON_MCP_IDENTITY__SERVERS until every agent has"),
    "ambiguous": (1, "An agent uses source at an address that is not in its registration."),
    "drift": (1, "A saved source name has another address."),
    "relay": (1, "An agent uses archive at an address that is not in its registration."),
    "upstream": (1, "An agent uses archive at an address that is not in its registration."),
    "workspace": (0, TOTAL_ONE),
    "other-archived": (0, TOTAL_ONE),
    "credential-relay": (1, "Agent agent-two (agent-two) saved credential conflicts"),
    "credential-direct": (1, "Agent agent-two (agent-two) saved credential conflicts"),
    "old-credential": (0, "Agent agent-two (agent-two) saved credential for source stays unused"),
    "sign-in": (1, "Agent agent-two (agent-two) saved sign-in conflicts"),
    "pending": (0, TOTAL_ONE),
    "connector": (1, "Agent agent-two (agent-two) saved connector conflicts"),
    "registered-missing": (1, "Registered agent local has 0 active matches"),
    "registered-twice": (1, "Registered agent agent-one has 2 active matches"),
    "qualified": (0, "prompt alias/send_note would become post_note"),
    "web": (0, TOTAL_ONE),
    "web-policy": (1, "connection source required False"),
    "web-required": (1, "connection source required True"),
    "host-policy": (1, "connection source/send_note ask"),
    "foreign-alias": (1, "Space north old servers alias"),
    "unbound-alias": (0, TOTAL_ONE),
    "unknown-qualified": (1, "prompt alias/missing_note needs review"),
    "unclaimed": (1, f"effective saved deny/chat in room {ROOM}"),
    "unclaimed-wide": (1, f"effective saved deny/chat in room {ROOM}"),
    "unclaimed-other": (1, "effective saved ask/chat in room side"),
    "unclaimed-empty": (1, "effective saved deny/chat in Space north for agent-one"),
    "standin-deny": (1, "effective saved deny/chat in workspace for agent-one"),
    "standin-north": (0, "effective saved ask/chat in Space north for agent-one"),
    "standin-unknown": (1, "calling agent needs review in workspace"),
    "unknown-slash": (1, "prompt [unrecognized reference] needs review. Undeclared tool."),
    "unknown-mcp": (1, "prompt [unrecognized reference] needs review. Undeclared tool."),
    "sign-in-former": (1, "uses an old server name at another address"),
    "sign-in-foreign": (0, TOTAL_ONE),
    "cleanup": (1, FAILED),
    "missing-workspace": (1, "The workspace Space row is missing."),
    "retained": (1, "Space south retained outside the stored policy"),
    "room-set": (0, "Space rooms pinned agent needs review"),
    "claim": (0, "Space rooms agent claim needs review"),
    "claim-old-rule": (1, "Space rooms agent claim needs review"),
    "stale-claim-old-rule": (1, "Space workspace agent claim needs review"),
    "claim-other-rule": (0, "Space rooms agent claim needs review"),
    "unserved-pins": (0, TOTAL_ONE),
    "unserved-pin-rule": (1, "destination placement needs review"),
    "unserved-pin-workspace-rule": (0, "effective saved ask/chat in workspace for agent-one"),
    "different": (0, "Space north claimed by agent-two"),
    "unknown-space": (1, f"Room {ROOM} has an unknown Space"),
    "outside": (1, f"Room {ROOM} is outside the stored Space policy"),
    "dangling": (1, "Rule source/send_note refers to an unknown Space"),
    "keyless": (1, "destination cannot serve an agent Daimon holds itself"),
    "operator": (1, "Operator deny source/send_note -> destination/post_note uncovered"),
    "covered": (1, "Operator deny source/send_note -> destination/post_note covered"),
    "server-gap": (1, "Operator deny source -> destination uncovered"),
    "alias-deny": (0, "Operator deny alias/send_note -> destination/post_note covered"),
    "effect": (1, "Operator write source/send_note -> destination/post_note uncovered"),
    "operator-gone": (1, "Operator deny source/erase_note has no declared successor"),
    "target-deny": (1, "operator deny destination/post_note"),
    "rule-alias": (0, "effective saved deny/chat"),
    "wildcard": (1, "effective saved deny/chat"),
    "inherited": (0, "effective saved deny/chat"),
    "sibling": (0, "effective saved deny/chat"),
    "other-room": (0, "effective saved ask/chat"),
    "cleared-alias": (0, "effective saved ask/chat"),
    "meetings": (1, "Space north carried setting meetings"),
    "drive": (1, "Space north carried setting drive"),
    "integrations": (1, "Space north carried setting integrations"),
    "empty-carried": (0, TOTAL_ONE),
    "converted": (0, "Space north receiver settings already present"),
    "default-pin": (0, f"Room {ROOM} agent agent-one"),
    "prepared-pin": (0, f"Room {ROOM} agent agent-two"),
    "changed-default": (0, f"Room {ROOM} agent agent-one"),
    "wrong": (1, "The receiver belongs to another workspace."),
    "unknown": (1, "Choose a configured signed receiver."),
    "ineligible": (1, "Choose an eligible signed receiver."),
    "archived": (1, "The workspace is not active."),
    "retired": (1, "The workspace is not active."),
    "failed": (1, FAILED),
    "pair": (1, "expected one toolset for archive"),
    "duplicate": (1, "expected one toolset for source"),
    "disabled": (1, "left (unmapped) Another old server may provide this tool."),
    "ask": (0, "toolset source default True always_ask"),
    "override": (0, "toolset source/send_note False always_ask"),
    "prompt": (1, "prompt erase_note needs review. Remove notes by hand."),
    "undeclared": (1, "prompt move_note needs review. Undeclared tool."),
    "output": (0, "Agent safe name [redacted] (agent-two)"),
    "collision": (1, "destination is at another address"),
    "both": (1, "destination is at another address"),
    "reserved": (1, "destination is at another address"),
    "overlap": (1, "receiver endpoint already saved as alias"),
    "direct": (1, "receiver endpoint already saved as alias"),
    "path": (1, "receiver endpoint already saved as alias"),
    "orphan-old": (1, "orphan toolset source"),
    "orphan-new": (1, "orphan toolset destination"),
    "absent": (0, "left (ownerless) Its agent is gone, so this rule holds for no one."),
    "absent-claimed": (1, MISSING_OWNER),
    "absent-space": (1, MISSING_OWNER),
    "detached": (1, EXCLUDED_OWNER),
    "admitted": (0, TOTAL_ONE),
    "standin": (0, TOTAL_ONE),
    "local": (1, "connection source/send_note deny"),
    "implicit": (1, "implicit toolset source default auto"),
    "extension": (1, "toolset source/send_note False always_ask"),
    "invalid": (1, FAILED),
    "space": (1, "Space north old servers archive, source"),
    "ready": (0, "Space north receiver destination present"),
    "settings": (1, "Space north settings retained for source"),
    "pin": (0, "Space north receiver destination present"),
    "unlisted": (0, "Space north receiver destination present"),
    "stale": (1, "Space north has no stored row"),
    "room": (0, f"Room {ROOM} agent agent-two"),
    "alias": (1, "Space north old servers alias"),
    "pinned-alias": (1, "Space north settings retained for room-alias"),
    "role-space-alias": (1, "Space north settings retained for room-alias"),
    "unlisted-alias": (1, "does not list this agent"),
    "excluded": (1, "destination does not list this agent"),
    "local-clean": (1, "destination cannot serve an agent Daimon holds itself"),
    "unknown-shape": (1, FAILED),
    "archived-owner": (0, "left (ownerless) Its agent is gone, so this rule holds for no one."),
    "space-only": (1, "Space north receiver destination missing"),
    "bad-policy": (1, FAILED),
    "duplicate-config": (1, FAILED),
}

EARLY = {"unknown", "ineligible", "wrong", "archived", "retired"}
INCOMPLETE = EARLY | {
    "cleanup",
    "unregistered",
    "ambiguous",
    "drift",
    "relay",
    "upstream",
    "failed",
    "invalid",
    "unknown-shape",
    "bad-policy",
    "duplicate-config",
}
LOCAL = {
    "local",
    "implicit",
    "extension",
    "unknown-shape",
    "local-clean",
    "archived-owner",
    "web-policy",
    "web-required",
    "host-policy",
    "keyless",
}
PINNED_ALIAS_CASES = {"pinned-alias", "role-space-alias", "unlisted-alias"}
SPACE_CASES = {
    *PINNED_ALIAS_CASES,
    *UNSERVED_REACH_CASES,
    "foreign-alias",
    "unclaimed",
    "unclaimed-wide",
    "unclaimed-empty",
    "standin-north",
    "unclaimed-other",
    "missing-workspace",
    "retained",
    "room-set",
    "claim",
    "claim-old-rule",
    "stale-claim-old-rule",
    "claim-other-rule",
    "unserved-pins",
    "unserved-pin-rule",
    "unserved-pin-workspace-rule",
    "different",
    "unknown-space",
    "outside",
    "dangling",
    "meetings",
    "drive",
    "integrations",
    "empty-carried",
    "converted",
    "default-pin",
    "prepared-pin",
    "changed-default",
    "space",
    "ready",
    "settings",
    "pin",
    "unlisted",
    "stale",
    "room",
    "alias",
    "space-only",
    "bad-policy",
    "off-elsewhere",
    "off-elsewhere-room",
    "deny-elsewhere-room",
    "ask-elsewhere-room",
    "deny-elsewhere-asked",
    "deny-elsewhere-operator",
    "spare-space",
}


def _preview_tool(name: str, case: str) -> dict[str, object]:
    policy = "always_ask" if case == "ask" else "always_allow"
    override = {
        "name": "send_note",
        "enabled": False,
        "permission_policy": {"type": "always_ask"},
    }
    if case == "gone-off":
        override["name"] = "erase_note"
    if case == "gone-off-carried":
        override["name"] = "total_note"
    off = {
        "override",
        "extension",
        "duplicate-config",
        "gone-off",
        "gone-off-carried",
        "off-elsewhere",
        "off-elsewhere-room",
        "off-elsewhere-unserved-room",
    }
    overrides = [override] if case in off else []
    if case == "duplicate-config":
        overrides.append(override)
    return {
        "type": "mcp_toolset",
        "mcp_server_name": name,
        "default_config": {
            "enabled": case != "disabled",
            "permission_policy": {"type": policy},
        },
        "configs": overrides,
    }


def _preview_agents(tenant: TenantRow, case: str) -> list[BetaManagedAgentsAgent]:
    bindings = {"source": SOURCE, "archive": OTHER}
    if case == "unattached":
        del bindings["archive"]
    if case == "own-relay":
        bindings["source"] = "https://deployment.example/mcp-identity/source"
    if case == "relay":
        bindings["archive"] = DESTINATION + "/"
    if case == "upstream":
        bindings["archive"] = RECEIVER
    if case in {"collision", "both"}:
        bindings["destination"] = "https://private-marker.example/mcp"
    if case in {
        "alias",
        "qualified",
        "alias-deny",
        "unknown-qualified",
        "unknown-slash",
        "unknown-mcp",
        "foreign-alias",
        "unbound-alias",
    }:
        bindings["alias"] = SOURCE + "/"
    if case == "invalid":
        bindings["bad"] = "without-a-host"
    if case in {"other-relay", "scoped-relay", "unregistered-relay"}:
        bindings["elsewhere"] = "https://deployment.example/mcp-identity/elsewhere"
    if case in LOCAL - {"archived-owner"}:
        del bindings["source"]
    tools = [
        _preview_tool(name, case if name == "source" else "")
        for name in bindings
        if case != "pair" or name != "archive"
    ]
    if case == "gone-off-default-off":
        tools = [
            _toolset("source", default=False, erase_note=False),
            _toolset("archive", default=False),
        ]
    if case == "gone-on-other-server":
        tools = [_toolset("source", erase_note=False), _toolset("archive", erase_note=True)]
    if case == "gone-off-all-off-by-name":
        every = {tool: False for tool, _ in DECLARATIONS.tools}
        tools = [_toolset("source", erase_note=False, **every)]
    if case == "duplicate":
        tools.append(_preview_tool("source", ""))
    prompt = {"prompt": "erase_note", "undeclared": "move_note"}.get(case, "send_note")
    if case == "qualified":
        prompt = (
            "alias/send_note mcp__alias__send_note "
            "alias/same_note mcp__alias__same_note. "
            "other/send_note other/same_note "
            "https://private-marker.example/alias/look_note "
            "https://private-marker.example/(alias/search.notes)"
        )
    if case == "unknown-qualified":
        prompt = "alias/missing_note"
    if case == "unknown-slash":
        prompt = "alias/search.notes"
    if case == "unknown-mcp":
        prompt = "mcp__alias__search.notes"
    first = ma_agent(
        id="agent-one",
        name="agent-one",
        version=3,
        metadata=tenant_metadata(tenant.id, "agent-one"),
        system=f"private-marker {prompt}",
        mcp_servers=[{"type": "url", "name": n, "url": u} for n, u in bindings.items()],
        tools=tools,
    )
    other: dict[str, str] = {}
    if case == "ambiguous":
        other["source"] = OTHER
    if case == "reserved":
        other["destination"] = "https://private-marker.example/mcp"
    if case == "overlap":
        other["alias"] = DESTINATION
    if case == "direct":
        other["alias"] = RECEIVER
    if case == "path":
        other["alias"] = "https://deployment.example:443/MCP-IDENTITY/%64estination?x=1"
    extra = [_preview_tool(name, "") for name in other]
    if case in PINNED_ALIAS_CASES:
        other["room-alias"] = SOURCE
        extra.append(_preview_tool("room-alias", ""))
    if case == "foreign-alias":
        other["alias"] = "https://unrelated.example/mcp"
        extra.append(_preview_tool("alias", "ask"))
    if case in {"orphan-old", "orphan-new"}:
        extra.append(_preview_tool("source" if case == "orphan-old" else "destination", ""))
    second_prompt = "alias/send_note" if case in {"foreign-alias", "unbound-alias"} else ""
    if case in {"sign-in-former", "sign-in-foreign"}:
        second_prompt = "former/same_note"
    second = ma_agent(
        id="agent-two",
        name=f"safe\nname {CANARY}" if case == "output" else "agent-two",
        metadata=tenant_metadata(tenant.id, "agent-two"),
        system=second_prompt,
        mcp_servers=[{"type": "url", "name": n, "url": u} for n, u in other.items()],
        tools=extra,
    )
    if case == "unserved-pins":
        return [
            first,
            second,
            *(
                ma_agent(
                    id=agent_id,
                    name="duplicate-agent",
                    metadata=tenant_metadata(tenant.id, "duplicate-agent"),
                )
                for agent_id in ("duplicate-one", "duplicate-two")
            ),
        ]
    if case == "registered-twice":
        duplicate = ma_agent(
            id="agent-three",
            name="agent-one",
            metadata=tenant_metadata(tenant.id, "agent-one"),
        )
        return [second, first, duplicate]
    return [second, first]


async def _preview_local(
    sessions: async_sessionmaker[AsyncSession], tenant: TenantRow, case: str
) -> str:
    scope = owned_scope(tenant.id, None)
    agents = SelfHostedAgents(sessions)
    values: dict[str, object] = {
        "name": "source",
        "url": SOURCE,
        "tool_policy": {"send_note": "deny"} if case == "local" else {},
    }
    if case in {"web-policy", "web-required"}:
        values.update(
            credential_ref="HARNESS_MCP_CRED_EXAMPLE",
            tool_policy={"allowed_tools": ["send_note"]},
        )
    if case == "host-policy":
        values.update(
            transport="sse",
            tool_policy={"allowed_tools": ["send_note"], "send_note": "ask"},
        )
    connection = MCPConnection.model_validate(values)
    neutral = ToolSpec(name="source", kind="mcp_toolset", permission="auto")
    search = ToolSpec(name="web_search", kind="builtin")
    tools: tuple[ToolSpec, ...] | None = None
    if case in {"local", "local-clean", "keyless"}:
        tools = (neutral,)
    if case == "web":
        tools = (search,)
    if case in {"web-policy", "web-required"}:
        tools = (search, neutral)
    if case == "host-policy":
        tools = (neutral,)
    spec = AgentSpec(
        name="local",
        model=ModelRef(
            provider="openai" if case in {"web", "web-policy", "web-required"} else "selfhosted",
            id="example",
        ),
        tools=tools,
        mcp_servers=None if case == "web" else (connection,),
    )
    record = await agents.create(scope, spec, key="preview-local")
    if case in {"web-policy", "web-required"}:
        policy = {"allowed_tools": ["send_note"], "required": case == "web-required"}
        provider_connection = MCPConnection.model_validate({**values, "tool_policy": policy})
        provider_spec = spec.model_copy(update={"mcp_servers": (provider_connection,)})

        def refuse_network(request: httpx.Request) -> httpx.Response:
            raise AssertionError(request.method)

        async with build_async_openai(transport=httpx.MockTransport(refuse_network)) as client:
            context = Context(SDKTransport(client), "project", "openai.persistent_workspace", None)
            body = agent_body(provider_spec, context)
            assert body["tools"]

        # The local writer currently accepts only harness permission labels.
        # Exercise the reader with the provider-validated stored representation.
        async with sessions.begin() as session:
            await session.execute(
                text(
                    "UPDATE selfhosted_agents SET spec = "
                    "jsonb_set(spec, '{mcp_servers,0,tool_policy}', CAST(:policy AS jsonb)) "
                    "WHERE tenant_id = :tenant AND id = :agent"
                ),
                {"policy": json.dumps(policy), "tenant": tenant.id, "agent": record.ref.id},
            )
    if case == "archived-owner":
        await agents.archive(scope, record.ref, key="archive-local")
    if case in {"extension", "unknown-shape"}:
        native = _preview_tool("source", "extension")
        if case == "unknown-shape":
            native["unexpected"] = True
        extensions = [
            {
                "namespace": "anthropic.agent_tools",
                "version": 1,
                "value": {"tools": [native]},
            }
        ]
        # Deliberately seed a historical shape the current writer rejects.
        async with sessions.begin() as session:
            await session.execute(
                text(
                    "UPDATE selfhosted_agents SET spec = "
                    "jsonb_set(spec, '{extensions}', CAST(:payload AS jsonb)) "
                    "WHERE tenant_id = :tenant AND id = :agent"
                ),
                {
                    "payload": json.dumps(extensions),
                    "tenant": tenant.id,
                    "agent": record.ref.id,
                },
            )
    return record.ref.id


async def _preview_spaces(session: AsyncSession, tenant: TenantRow, case: str) -> None:
    servers: dict[str, dict[str, object]] = {"destination": {}}
    if case == "space":
        servers = {"source": {}, "archive": {}}
    if case == "settings":
        servers["source"] = {"private-marker": CANARY}
    if case == "space-only":
        servers = {}
    if case == "alias":
        servers["alias"] = {}
    if case in PINNED_ALIAS_CASES:
        servers["room-alias"] = {"scope": "test"}
    pin = {
        "pin": "missing",
        "unlisted": "agent-two",
        "foreign-alias": "agent-two",
        "standin-north": "agent-two",
        "room": "agent-two",
        "deny-elsewhere-asked": "agent-two",
    }.get(case, "agent-one")
    if case == "foreign-alias":
        servers["alias"] = {}
    pinned = {
        *UNSERVED_REACH_CASES,
        "pinned-alias",
        "unlisted-alias",
        "room",
        "default-pin",
        "prepared-pin",
        "changed-default",
        "unclaimed",
        "unclaimed-wide",
        "unclaimed-other",
        "off-elsewhere-room",
        "deny-elsewhere-room",
        "ask-elsewhere-room",
        "deny-elsewhere-operator",
    }
    rooms = [ROOM] if case in pinned else []
    if case == "room":
        rooms.append(ROOM_WITHOUT_AGENT)
    carried: dict[str, object] = {}
    if case in {"meetings", "integrations"}:
        carried[case] = [{"private-marker": CANARY}]
    if case == "drive":
        carried["drive"] = {"folders": [CANARY]}
    if case == "empty-carried":
        carried = {
            "meetings": [],
            "drive": {"folders": [], "personal_access": False},
            "integrations": None,
        }
    if case == "converted":
        servers["destination"] = {"meetings": [{"private-marker": CANARY}]}
    declared: dict[str, dict[str, object]] = {
        "north": {
            "member_roles": [ROLE],
            "agent": pin,
            "mcp_servers": servers,
            "rooms": rooms,
            **carried,
        }
    }
    if case == "spare-space":
        declared["south"] = {"member_roles": [ROLE], "mcp_servers": {}, "rooms": []}
    policy = TenantAccessPolicy.model_validate({"spaces": declared})
    await set_access_policy(session, tenant_id=tenant.id, policy=policy)
    if case != "stale":
        pinned_rooms = {name: rooms if name == "north" else [] for name in declared}
        await put_named_spaces(session, tenant_id=tenant.id, rooms=pinned_rooms)
    if case in {"prepared-pin", "changed-default"}:
        await mark_prepared(
            session,
            tenant_id=tenant.id,
            default_agent_name="agent-two",
            now=datetime.now(UTC),
        )
    if rooms or case == "role-space-alias":
        await set_fields(
            session,
            tenant_id=tenant.id,
            scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=ROOM),
            agent_name=(
                "agent-two"
                if case in {"room", "prepared-pin"} | PINNED_ALIAS_CASES | UNSERVED_REACH_CASES
                else "agent-one"
            ),
        )
    if case == "bad-policy":
        await session.execute(
            text("UPDATE tenant_access_policies SET policy = 'null'::jsonb WHERE tenant_id = :id"),
            {"id": tenant.id},
        )
    north = named_space_id(tenant.id, "north")
    workspace = workspace_space_id(tenant.id)
    if case in {"unclaimed", "unclaimed-wide", "unclaimed-other", "unclaimed-empty"}:
        await store.set_rule(
            session,
            tenant_id=tenant.id,
            agent_id=f"space:{north}",
            agent_name="space",
            tool_key="destination/*",
            server_url=DESTINATION,
            rule="deny",
            scope="chat",
            expected_revision=0,
            set_by="admin",
            actor=ADMIN,
        )
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="spaces",
            value="on",
            set_by=None,
            surface="cli",
        )
        saved = await store.list_stored_rules(session, tenant_id=tenant.id)
        source = next(row for row in saved if row.tool_key == "source/send_note")
        wildcard = next(row for row in saved if row.tool_key == "destination/*")
        assert source.space_id is None
        assert wildcard.space_id == north

    if case == "missing-workspace":
        await session.execute(
            text("UPDATE spaces SET kind = 'space', label = 'south' WHERE id = :id"),
            {"id": workspace},
        )
    if case == "retained":
        await put_named_spaces(session, tenant_id=tenant.id, rooms={"north": [], "south": []})
    if case in {"unserved-pin-rule", "unserved-pin-workspace-rule", "unserved-pins"}:
        pins = UNSERVED_PINS if case == "unserved-pins" else {ROOM: "agent-two"}
        for room, agent in pins.items():
            await set_fields(
                session,
                tenant_id=tenant.id,
                scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=room),
                agent_name=agent,
            )
    if case in {"room-set", "claim", "claim-old-rule", "claim-other-rule"}:
        held = uuid.uuid4()
        await session.execute(
            text(
                "INSERT INTO spaces (id, tenant_id, kind, label, pinned_agent_name) "
                "VALUES (:id, :tenant, 'room_set', 'rooms', 'removed')"
            ),
            {"id": held, "tenant": tenant.id},
        )
        if case != "room-set":
            await session.execute(
                text(
                    "INSERT INTO space_agents "
                    "(tenant_id, agent_uuid, ma_agent_id, agent_name, space_id) "
                    "VALUES (:tenant, :uuid, 'removed', 'removed', :space)"
                ),
                {"tenant": tenant.id, "uuid": uuid.uuid4(), "space": held},
            )
            await session.execute(
                text(
                    "UPDATE agent_tool_rules SET space_id = :space "
                    "WHERE tenant_id = :tenant AND agent_id = 'removed'"
                ),
                {"tenant": tenant.id, "space": held},
            )
    if case == "stale-claim-old-rule":
        await session.execute(
            text("UPDATE space_agents SET agent_name = 'old-name' WHERE tenant_id = :tenant"),
            {"tenant": tenant.id},
        )
    if case == "different":
        await session.execute(
            text(
                "INSERT INTO space_agents "
                "(tenant_id, agent_uuid, ma_agent_id, agent_name, space_id) "
                "VALUES (:tenant, :uuid, 'agent-two', 'agent-two', :space)"
            ),
            {"tenant": tenant.id, "uuid": uuid.uuid4(), "space": north},
        )
    if case == "outside":
        await put_named_spaces(session, tenant_id=tenant.id, rooms={"north": [ROOM]})
    if case in {"unknown-space", "dangling"}:
        # A foreign Space exists, but is absent from this tenant's inventory.
        other = await make_tenant(session, workspace_id="foreign-space")
        foreign = workspace_space_id(other.id)
        if case == "unknown-space":
            await session.execute(
                text(
                    "INSERT INTO space_rooms (tenant_id, channel_id, space_id) "
                    "VALUES (:tenant, :room, :space)"
                ),
                {"tenant": tenant.id, "room": ROOM, "space": foreign},
            )
        else:
            await _save(session, tenant, SEND_ASK)
            await session.execute(
                text(
                    "UPDATE agent_tool_rules SET space_id = :space "
                    "WHERE tenant_id = :tenant AND tool_key = 'source/send_note'"
                ),
                {"tenant": tenant.id, "space": foreign},
            )


async def _attach(session: AsyncSession, tenant: TenantRow) -> None:
    """One Space that attaches the receiver, so that agents can be served at all."""
    space: dict[str, object] = {
        "member_roles": [ROLE],
        "mcp_servers": {"destination": {}},
        "rooms": [],
    }
    policy = TenantAccessPolicy.model_validate({"spaces": {"north": space}})
    await set_access_policy(session, tenant_id=tenant.id, policy=policy)
    await put_named_spaces(session, tenant_id=tenant.id, rooms={"north": []})


def _preview_rows(case: str, local_id: str) -> tuple[Saved, ...]:
    if case == "unserved-pin-rule":
        return (replace(SEND_ASK, room=ROOM),)
    if case == "unserved-pin-workspace-rule":
        return (replace(SEND_ASK, agent="space"),)
    if case == "claim-old-rule":
        return (replace(SEND_ASK, agent="removed"),)
    if case == "claim-other-rule":
        return (Saved("unrelated/read", "ask", "https://unrelated.example/mcp", agent="removed"),)
    if case in {"allow-elsewhere-unserved-room", "stale-claim-old-rule"}:
        return (replace(SEND_ASK, rule="allow"),)
    if case == "off-elsewhere-unserved-room":
        return ()
    if case.startswith("deny-elsewhere"):
        return (SEND_DENY,)
    if case in {"no-reads", "one-read"}:
        look = Saved("source/look_note", "ask")
        files = Saved("archive/compute_list_files", "deny", OTHER)
        return (look, files) if case == "no-reads" else (look,)
    if case == "unclaimed":
        return (Saved("source/send_note", "ask", room=ROOM),)
    if case == "unclaimed-other":
        return (Saved("source/send_note", "ask", room="side"),)
    if case == "dangling":
        return ()
    if case in {"operator", "covered", "server-gap", "alias-deny", "effect", "operator-gone"}:
        return ()
    if case == "rule-alias":
        return SEND_ASK, OCCUPIED_ALLOW, ALIAS_DENY
    if case == "wildcard":
        return SEND_ASK, Saved("destination/*", "deny", DESTINATION)
    if case == "inherited":
        return Saved("source/send_note", "ask", room="side"), ALIAS_DENY
    if case == "sibling":
        return SEND_DENY, Saved("archive/push_note", "ask", OTHER, room="side")
    if case == "other-room":
        return (
            Saved("source/send_note", "ask", room="side"),
            Saved("destination/*", "deny", DESTINATION, room="elsewhere"),
        )
    if case == "cleared-alias":
        return SEND_ASK, Saved("destination-alias/post_note", None, DESTINATION)
    if case == "merge":
        return (
            SEND_ASK,
            Saved("archive/push_note", "deny", OTHER),
            Saved("alias/erase_note", "ask", OTHER, room="side"),
            Saved("source/clear_note", None),
            Saved("ignored/look_note", "deny", RECEIVER),
            OCCUPIED_ALLOW,
        )
    if case in {"same", "scope"}:
        scope: store.Scope = "chat" if case == "same" else "chat_and_routines"
        return SEND_ASK, Saved("archive/push_note", "ask", OTHER, scope=scope)
    if case == "shared":
        return SEND_ASK, Saved("archive/push_note", "deny", OTHER, agent="space")
    if case == "held":
        return SEND_ASK, OCCUPIED_DENY
    if case == "blocked":
        return SEND_ASK, Saved("destination/post_note", "deny", RECEIVER)
    if case == "gone":
        return (Saved("source/erase_note", "deny"),)
    if case == "allow":
        return (Saved("source/send_note", "allow"),)
    if case == "drift":
        return SEND_ASK, Saved("archive/look_note", "deny", SOURCE)
    if case in {"absent", "absent-claimed"}:
        return (Saved("source/send_note", "ask", agent="removed"),)
    if case == "absent-space":
        # It names a Space this workspace does not have: nobody can tell whom it holds.
        return (Saved("source/send_note", "ask", agent=f"space:{uuid.UUID(int=0)}"),)
    if case in {"detached", "admitted"}:
        return (Saved("source/send_note", "ask", agent="agent-two"),)
    if case in {"sign-in-former", "sign-in-foreign"}:
        owner = "agent-two" if case == "sign-in-former" else "agent-one"
        return (Saved("former/send_note", "ask", agent=owner),)
    if case in {"standin-deny", "standin-north"}:
        caller = "agent-two" if case == "standin-north" else "agent-one"
        return (
            Saved("source/send_note", "ask", agent="space"),
            Saved("destination/*", "deny", DESTINATION, agent=caller),
        )
    if case in {"standin", "standin-unknown"}:
        return (Saved("source/send_note", "ask", agent="space"),)
    if case == "keyless":
        # Without the provider's key nobody lists the hosted agents, so this one may be there.
        return (Saved("source/send_note", "ask", agent="hosted"),)
    if case in LOCAL:
        return (Saved("source/send_note", "ask", agent=local_id),)
    if case == "space-only":
        return ()
    return (SEND_ASK,)


async def _preview_connections(session: AsyncSession, tenant: TenantRow, case: str) -> None:
    urls = {
        "credential-relay": DESTINATION + "/",
        "credential-direct": RECEIVER,
        "old-credential": SOURCE,
    }
    agent = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-two")
    if case in urls:
        await upsert_credential(
            session,
            tenant_id=tenant.id,
            agent_id=agent,
            mcp_server_url=urls[case],
            encrypted_token=CANARY.encode(),
        )
    if case not in {"sign-in", "sign-in-former", "sign-in-foreign", "pending", "connector"}:
        return
    account = await make_account(session, tenant=tenant)
    now = datetime.now(UTC)
    if case == "connector":
        await upsert_connector_token(
            session,
            tenant_id=tenant.id,
            agent_id=agent,
            account_id=account.id,
            server_url=RECEIVER,
            access_token_encrypted=CANARY.encode(),
            refresh_token_encrypted=None,
            token_endpoint="https://private-marker.example/token",
            client_id="private-marker",
            client_secret_encrypted=None,
            token_endpoint_auth_method="none",
            scope=None,
            resource=None,
            expires_at=None,
            refresh_owner="daimon",
            now=now,
        )
        return
    url = "https://private-marker.example/unrelated"
    server = "former" if case in {"sign-in-former", "sign-in-foreign"} else "destination"
    await create_credential_request(
        session,
        token="request-example",
        kind="mcp_oauth",
        tenant_id=tenant.id,
        agent_id=agent,
        account_id=account.id,
        target=server,
        mcp_server_url=url,
        requester_platform_user_id="100",
        channel_id=ROOM,
        expires_at=now,
        idempotency_key=uuid.uuid4(),
        target_ma_agent_id="agent-two",
        target_name="agent-two",
        requested_work=None,
    )
    await create_flow(
        session,
        state="flow-example",
        request_token="request-example",
        tenant_id=tenant.id,
        account_id=account.id,
        agent_id=agent,
        server_name=server,
        mcp_server_url=url,
        redirect_uri="https://private-marker.example/callback",
        code_verifier=CANARY,
        expires_at=now,
    )
    if case != "pending":
        await mark_flow_completed(session, state="flow-example", now=now)


@pytest.mark.fresh_schema
@pytest.mark.parametrize("case", PREVIEWS)
async def test_swap_preview(
    db_session: AsyncSession,
    migrated_rules: None,
    tmp_path: Path,
    case: str,
) -> None:
    code, message = PREVIEWS[case]
    tenant = await make_tenant(db_session)
    await make_tenant(db_session, platform="cli", workspace_id="local")
    if case == "workspace":
        await make_tenant(db_session, platform="slack", workspace_id=tenant.external_id)
        await make_tenant(db_session, workspace_id="another-workspace")
    if case == "other-archived":
        other = await make_tenant(db_session, workspace_id="old-workspace")
        await db_session.execute(
            text("UPDATE tenants SET archived_at = now() WHERE id = :id"), {"id": other.id}
        )
    if case in {"shared", "stale-claim-old-rule"} or "-elsewhere" in case:
        await _claim(db_session, tenant)
    if case == "absent-claimed":
        await _claim(db_session, tenant, "removed")
    await db_session.commit()
    engine = (await db_session.connection()).engine
    await db_session.rollback()
    sessions = async_sessionmaker(engine)
    local_id = ""
    if case in LOCAL or case == "web":
        local_id = await _preview_local(sessions, tenant, case)
    if case == "registered-missing":
        await _preview_local(sessions, tenant, "archived-owner")
    await _preview_connections(db_session, tenant, case)
    for row in _preview_rows(case, local_id):
        await _save(db_session, tenant, row)
    if case in SPACE_CASES:
        await _preview_spaces(db_session, tenant, case)
    elif case != "no-space":
        await _attach(db_session, tenant)
    if case == "archived":
        await db_session.execute(
            text("UPDATE tenants SET archived_at = now() WHERE id = :id"), {"id": tenant.id}
        )
    if case == "retired":
        await db_session.execute(
            text("UPDATE tenants SET retired_at = now() WHERE id = :id"), {"id": tenant.id}
        )
    await db_session.commit()

    declaration = _receiver(tenant).model_dump(mode="json")
    allowed = ["agent-one"]
    if case in LOCAL - {"archived-owner"} or case in {"web", "registered-missing"}:
        allowed.append("local")
    if case in {
        "room",
        "prepared-pin",
        "changed-default",
        "foreign-alias",
        "different",
        "pinned-alias",
        "role-space-alias",
    }:
        allowed.append("agent-two")
    if case == "keyless":
        allowed = ["local"]
    if case in {"excluded", "both"}:
        allowed = ["agent-two"]
    if case in {"admitted", "sign-in-former", "standin-north", "deny-elsewhere-asked"}:
        allowed.append("agent-two")
    if case == "ineligible":
        allowed = []
    declaration["agents"] = allowed
    if case == "wrong":
        declaration["workspaces"] = ["discord:elsewhere"]
    if case == "unserved":
        declaration["channel_scoped"] = True
    denied = {
        "operator": ["source/send_note"],
        "covered": ["source/send_note", "destination"],
        "server-gap": ["source", "destination/post_note"],
        "alias-deny": ["alias/send_note", "destination/post_note"],
        "operator-gone": ["source/erase_note"],
        "target-deny": ["destination/post_note"],
        "deny-elsewhere-operator": ["destination/post_note"],
    }
    registered = [e for e in OLD_SERVERS if case != "unregistered" or e["name"] != "archive"]
    if case in {"other-relay", "scoped-relay"}:
        registered.append(
            {
                "name": "elsewhere",
                "url": "https://service.example/elsewhere",
                "issuer": "example-issuer",
                "audience": "elsewhere",
                "channel_scoped": case == "scoped-relay",
            }
        )
    safety = {
        "denied": denied.get(case, []),
        "effects": {"source/send_note": "write"} if case == "effect" else {},
    }
    deployment = Settings.model_validate(
        {
            "defaults_root": tmp_path,
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "cli": {"local_user": "operator"},
            "mcp": {"public_url": PUBLIC},
            "mcp_identity": {"servers": [declaration, *registered]},
            "tool_safety": safety,
        }
    )
    loop = asyncio.get_running_loop()
    calls: list[tuple[str, str]] = []
    remote = _preview_agents(tenant, case)

    def serve(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        if case == "failed":
            return httpx.Response(500, json={"error": {"message": "private-marker"}})
        return list_response([agent.model_dump(mode="json") for agent in remote])

    def run(coro: Coroutine[Any, Any, None]) -> None:
        asyncio.run_coroutine_threadsafe(coro, loop).result()

    closed: list[bool] = []
    if case != "standin-unknown":
        (tmp_path / "config.yaml").write_text("agent_name: agent-one\n", encoding="utf-8")

    @asynccontextmanager
    async def runtime() -> AsyncIterator[CliRuntime]:
        try:
            async with (
                build_runtime(deployment, engine=engine) as rt,
                build_no_retry_anthropic(serve) as client,
            ):
                if case == "keyless":
                    client.api_key = ANTHROPIC_UNCONFIGURED_PLACEHOLDER
                yield replace(rt, anthropic=client)
            if case == "cleanup":
                raise OSError("private-marker")
        finally:
            closed.append(True)

    path = tmp_path / "names.yaml"
    doc = NAMES.document()
    doc["servers"] = {"source": "Use the new server.", "archive": "Use the new server."}
    path.write_text(json.dumps(doc), encoding="utf-8")
    target = "absent" if case == "unknown" else "destination"
    args = ["swap-server", "--from", "source", "--from", "archive", "--to", target]
    if case == "keyless":
        del args[3:5]
    with statements(engine) as sent:
        result = await asyncio.to_thread(
            CliRunner().invoke,
            cutover.cutover_app,
            [*args, "--names", str(path), "--dry-run"],
            obj=cutover.SwapHost(runtime, run),
        )
    assert closed == [True]
    assert result.exit_code == code, (result.output, result.exception)
    assert message in result.stdout, result.output
    if case in {
        "unclaimed",
        "unclaimed-wide",
        "unclaimed-other",
        "unclaimed-empty",
        "standin-deny",
        "covered",
        "wildcard",
    }:
        assert "It could use none of the reads of destination" in result.stdout
    assert "private-marker" not in result.output
    assert CANARY not in result.output
    assert "https://" not in result.output
    assert "Nothing was written." in result.stdout
    assert_read_only(sent)
    if case in EARLY or case == "keyless":
        assert not calls
    else:
        assert calls == [("GET", "/v1/agents")]
    if case in INCOMPLETE:
        assert "Would move" not in result.output
        return

    assert sum("REPEATABLE READ, READ ONLY" in sql for sql in sent) == 1
    assert sum("FROM agent_tool_rules" in sql and "ORDER BY" in sql for sql in sent) == 1
    assert any("FROM selfhosted_agents" in sql for sql in sent)
    assert any("FROM spaces" in sql for sql in sent)
    if case != "missing-workspace":
        assert "Space workspace" in result.stdout
    if case not in {"output", "keyless"} | PINNED_ALIAS_CASES:
        assert "Agent agent-two (agent-two) v1 no old connection" in result.stdout
    last = result.stdout.splitlines()[-1]
    if case in {"workspace", "other-archived"}:
        assert "REPEATABLE READ, READ ONLY" in sent[0]
        assert last == TOTAL_ONE
    if case in {"credential-relay", "credential-direct", "old-credential", "sign-in", "connector"}:
        assert "Agent agent-two (agent-two)" in result.stdout
        assert last == TOTAL_ONE
        reads = "\n".join(sent).lower()
        assert "encrypted_token" not in reads
        assert "access_token_encrypted" not in reads
        assert "refresh_token_encrypted" not in reads
        assert "code_verifier" not in reads
        assert "client_secret_encrypted" not in reads
    if case == "pending":
        assert "saved sign-in" not in result.stdout
    if case == "registered-twice":
        assert "would save" not in result.stdout
        assert last == TOTAL_LEFT
    if case == "qualified":
        for old in ("alias/send_note", "mcp__alias__send_note"):
            assert f"prompt {old} would become post_note" in result.stdout
        for old in ("alias/same_note", "mcp__alias__same_note"):
            assert f"prompt {old} would become same_note" in result.stdout
        assert "prompt other/" not in result.stdout
        assert "prompt alias/look_note" not in result.stdout
        assert result.stdout.count("would become post_note") == 2
        assert result.stdout.count("would become same_note") == 2
        assert last == TOTAL_ONE
    if case == "unknown-qualified":
        assert "would become missing_note" not in result.stdout
        assert last == TOTAL_ONE
    if case in {"unknown-slash", "unknown-mcp"}:
        assert result.stdout.count("needs review. Undeclared tool.") == 1
        assert "search.notes" not in result.stdout
        assert "would become" not in result.stdout
        assert last == TOTAL_ONE
    if case in {"sign-in-former", "sign-in-foreign"}:
        warning = (
            "Agent agent-two (agent-two) saved sign-in uses an old server name at another address"
        )
        prompt = "prompt former/same_note stays. This agent has no old connection"
        if case == "sign-in-former":
            assert warning in result.stdout
            assert prompt in result.stdout
        else:
            assert warning not in result.stdout
            assert prompt not in result.stdout
        assert last == TOTAL_ONE
    if case in {"unclaimed-empty", "standin-deny", "standin-north", "standin-unknown"}:
        line = next(
            line for line in result.stdout.splitlines() if "source/send_note=ask/chat" in line
        )
        assert line.startswith("Clash " if case == "standin-unknown" else "Rule ")
        assert "destination/post_note would save ask/chat expected revision 0" in line
        assert message in line
        if case == "standin-unknown":
            assert "effective saved" not in line
        elif case == "standin-north":
            assert "destination/*=deny/chat" not in line
        else:
            assert "destination/*=deny/chat" in line
        if case in {"unclaimed-empty", "standin-north"}:
            assert "effective saved ask/chat in workspace for agent-one" in line
            assert f"Room {ROOM}" not in result.stdout
        assert last == TOTAL_ONE
    if case in {"foreign-alias", "unbound-alias"}:
        second = [
            line for line in result.stdout.splitlines() if line.startswith("Agent agent-two ")
        ]
        assert all("toolset alias" not in line and "prompt alias/" not in line for line in second)
        assert ("Space north old servers alias" in result.stdout) is (case == "foreign-alias")
        assert "toolset alias default True always_allow" in result.stdout
        assert last == TOTAL_ONE
    if case in {"unclaimed", "unclaimed-wide", "unclaimed-other"}:
        line = next(
            line for line in result.stdout.splitlines() if "source/send_note=ask/chat" in line
        )
        assert "destination/post_note would save ask/chat expected revision 0" in line
        if case == "unclaimed-other":
            assert "effective saved ask/chat in room side" in line
            assert "destination/*=deny/chat" not in line
        else:
            assert f"effective saved deny/chat in room {ROOM}" in line
            assert f"Space {named_space_id(tenant.id, 'north')}" in line
            assert "destination/*=deny/chat" in line
            assert line.startswith("Rule ")
        assert last == TOTAL_ONE
    if case == "web":
        assert "Agent local (" in result.stdout
        assert last == TOTAL_ONE
    if case in {"web-policy", "web-required"}:
        required = case == "web-required"
        assert "blocked. This command can only move Claude agents" in result.stdout
        assert f"connection source required {required}" in result.stdout
        assert "connection source has a credential reference" in result.stdout
        assert "connection source has a tool allowlist" in result.stdout
        assert "connection source/send_note allowed" in result.stdout
        assert "connection source/* deny" in result.stdout
        assert "connection source/send_note ask" not in result.stdout
        assert "HARNESS_MCP_CRED_EXAMPLE" not in result.stdout
        assert last == TOTAL_ONE
    if case == "host-policy":
        assert "connection source transport sse" in result.stdout
        assert "connection source has a tool allowlist" in result.stdout
        assert "connection source/* deny" in result.stdout
        assert "connection source/send_note ask" in result.stdout
        assert last == TOTAL_ONE
    if case == "keyless":
        assert "Agent agent-one" not in result.stdout
        assert MISSING_OWNER in result.stdout
        assert last == TOTAL_LEFT
    if case in {"operator", "covered", "server-gap", "alias-deny", "effect", "operator-gone"}:
        assert last == "Would move 0 + already saved 0 + left 0 = 0 source rows"
    if case in {"rule-alias", "wildcard", "inherited", "other-room", "cleared-alias"}:
        assert "destination/post_note would save ask/chat" in result.stdout
        assert last == TOTAL_ONE
    if case == "rule-alias":
        assert "destination-alias/post_note=deny/chat" in result.stdout
        assert "expected revision 2" in result.stdout
    if case == "wildcard":
        assert "destination/*=deny/chat" in result.stdout
    if case == "inherited":
        assert "room side source/send_note=ask/chat" in result.stdout
    if case == "sibling":
        sibling = next(
            line for line in result.stdout.splitlines() if "room side archive/push_note" in line
        )
        assert "would save ask/chat" in sibling
        assert "effective saved deny/chat in room side" in sibling
        assert last == TOTAL_TWO
    if case == "target-deny":
        assert "would save ask/chat" in result.stdout
        assert last == TOTAL_ONE
    if case in {"meetings", "drive", "integrations"}:
        assert f"Space north carried setting {case}" in result.stdout
        assert last == TOTAL_ONE
    if case in {"empty-carried", "converted"}:
        assert "carried setting" not in result.stdout
    if case in {"default-pin", "prepared-pin", "changed-default", "room"}:
        assert "conflicting pins" not in result.stdout
        assert last == TOTAL_ONE
    if case == "clean":
        assert "Agent agent-one (agent-one) v3 would move archive, source" in result.stdout
        assert "prompt send_note would become post_note" in result.stdout
        assert "toolset source default True always_allow" in result.stdout
        assert "expected revision 0" in result.stdout
        assert last == TOTAL_ONE
    if case == "merge":
        assert "archive/push_note=deny/chat" in result.stdout
        assert "destination/post_note=allow/chat" in result.stdout
        assert "-> destination/post_note would save deny/chat" in result.stdout
        assert "expected revision 2" in result.stdout
        assert "room side alias/erase_note=ask/chat left (unmapped)" in result.stdout
        assert "source/clear_note=cleared/chat left (cleared)" in result.stdout
        assert "ignored/" not in result.stdout
        assert result.stdout.index("Rule ") < result.stdout.index("Agent agent-one")
        assert last == "Would move 2 + already saved 0 + left 2 = 4 source rows"
    if case == "scope":
        assert "archive/push_note=ask/chat_and_routines" in result.stdout
    if case == "same":
        assert result.stdout.count("-> destination/post_note") == 1
    if case == "held":
        assert last == "Would move 0 + already saved 1 + left 0 = 1 source rows"
    if case == "allow":
        assert "no saved rule in effect" in result.stdout
        assert last == TOTAL_ONE
    if case == "disabled":
        assert "toolset source default False always_allow" in result.stdout
        assert last == "Would move 1 + already saved 0 + left 5 = 6 source rows"
    if case == "gone-off":
        assert result.stdout.splitlines().count(GONE_OFF_NOTE) == 1
        assert last == TOTAL_ONE
    if case == "gone-off-carried":
        assert "The switched-off setting does not carry over." not in result.stdout
        assert last == TOTAL_TWO
    if case == "gone-off-default-off":
        assert "The switched-off setting does not carry over." not in result.stdout
        for tool, _ in DECLARATIONS.tools:
            assert f"destination/{tool} would save deny/chat" in result.stdout
        assert last == "Would move 11 + already saved 0 + left 0 = 11 source rows"
    if case == "gone-on-other-server":
        assert result.stdout.splitlines().count(GONE_OFF_NOTE) == 1, "off by name wins"
        assert last == TOTAL_ONE
    if case == "gone-off-all-off-by-name":
        assert "The switched-off setting does not carry over." not in result.stdout
        for tool, _ in DECLARATIONS.tools:
            assert f"destination/{tool} would save deny/chat" in result.stdout
    if case == "override":
        assert "-> destination/post_note would save deny/chat" in result.stdout
        assert last == TOTAL_TWO
    if "-elsewhere" in case:
        assert result.stdout.count(" would be unrestricted in ") == code
    if case in UNSERVED_REACH_CASES:
        assert f"Room {ROOM} agent agent-two is not served by destination" in result.stdout
    if case == "stale-claim-old-rule":
        assert "destination/post_note would save allow/chat" in result.stdout
        assert "blocked." not in result.stdout
        assert "Clash " not in result.stdout
    if case == "shared":
        assert f"Space {workspace_space_id(tenant.id)} room all" in result.stdout
        assert last == TOTAL_SHARED
    if case in {"absent-claimed", "absent-space"}:
        assert "ownerless" not in result.stdout
    if case.startswith("absent") or case in {"detached", "archived-owner", "excluded", "both"}:
        assert "would save" not in result.stdout
        assert last == TOTAL_LEFT
    if case == "both":
        assert "would move archive, source" in result.stdout
        assert "destination does not list this agent" in result.stdout
    if case == "output":
        assert "safe\nname" not in result.stdout
    if case in LOCAL - {"archived-owner"}:
        assert f"Agent local ({local_id}) v1" in result.stdout
        assert "expected one toolset for source" not in result.stdout
    if case == "extension":
        assert "toolset source default True always_allow" in result.stdout
    if case == "archived-owner":
        assert f"Agent local ({local_id})" not in result.stdout
    if case in SPACE_CASES:
        assert "Stored Space policy revision 1" in result.stdout
    if case == "space":
        assert "Space north receiver destination missing" in result.stdout
    if case in {"ready", "pin", "unlisted", "different", "room"}:
        assert "Space north agent " not in result.stdout
        assert "Space north row " in result.stdout
    if case == "unserved-pins":
        notices = [line for line in result.stdout.splitlines() if "is not served by" in line]
        assert notices == [
            f"Room {room} agent {agent} is not served by destination"
            for room, agent in UNSERVED_PINS.items()
        ]
    if case == "unserved-pin-workspace-rule":
        rule_line = next(line for line in result.stdout.splitlines() if line.startswith("Rule "))
        assert f"room {ROOM}" not in rule_line
    if case == "unlisted-alias":
        assert result.stdout.count("blocked. destination does not list this agent") == 1
        assert f"Room {ROOM} agent agent-two is not served by destination" in result.stdout
        assert "Space north old servers room-alias" not in result.stdout
        assert "Space north settings retained for room-alias" not in result.stdout
    if case == "space-only":
        assert last == "Would move 0 + already saved 0 + left 0 = 0 source rows"


@pytest.mark.fresh_schema
async def test_swap_plan_is_the_preview_input(
    db_session: AsyncSession,
    migrated_rules: None,
    tmp_path: Path,
) -> None:
    tenant = await make_tenant(db_session)
    await _save(db_session, tenant, SEND_ASK)
    await _preview_spaces(db_session, tenant, "room")
    (tmp_path / "config.yaml").write_text("agent_name: agent-one\n", encoding="utf-8")
    await db_session.commit()
    engine = (await db_session.connection()).engine
    await db_session.rollback()

    deployment = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "defaults_root": tmp_path,
            "cli": {"local_user": "operator"},
            "mcp": {"public_url": PUBLIC},
            "mcp_identity": {"servers": [_receiver(tenant).model_dump(mode="json"), *OLD_SERVERS]},
        }
    )
    remote = _preview_agents(tenant, "qualified")
    requests: list[str] = []

    def serve(request: httpx.Request) -> httpx.Response:
        requests.append(request.method)
        return list_response([agent.model_dump(mode="json") for agent in remote])

    async with (
        build_runtime(deployment, engine=engine) as runtime,
        build_no_retry_anthropic(serve) as client,
    ):
        rt = replace(runtime, anthropic=client)
        with statements(engine) as sent:
            plan = await build_plan(rt, ["source"], "destination", NAMES)

    assert_read_only(sent)
    assert requests == ["GET"]
    assert plan.registration.name == "destination"
    assert plan.registration.digest
    assert plan.spaces.base.rev == 1
    assert plan.spaces.named[0].spec.name == "north"
    assert plan.spaces.named[0].old_servers == ()
    callers = {(place.room, place.space): place.agent_id for place in plan.spaces.placements}
    assert callers[(ROOM, None)] == "agent-two"
    assert callers[(ROOM_WITHOUT_AGENT, None)] == "agent-one"
    assert callers[(None, "north")] == "agent-one"
    assert not plan.review

    first, second = plan.agents
    assert first.saved.id == "agent-one"
    assert first.saved.revision == 3
    assert first.backend == "anthropic"
    assert {alias.name for alias in first.aliases if alias.source} == {"alias", "source"}
    assert "alias" not in second.qualifiers
    assert first.replacement is not None
    assert "alias/same_note" not in first.replacement
    assert "mcp__alias__same_note" not in first.replacement
    assert "other/same_note" in first.replacement
    assert "https://private-marker.example/alias/look_note" in first.replacement

    (decision,) = plan.moves
    assert decision.move.target is not None
    assert decision.move.target.expected_revision == 0
    assert decision.move.target.rule.rule == "ask"
    assert decision.rooms[0].rule is not None
    assert decision.rooms[0].rule.rule == "ask"
    assert len(plan.report.outcomes) == 1

    with statements(engine) as rendered:
        lines, code = render_plan(plan)
        assert render_plan(plan) == (lines, code)
    assert not rendered
    assert requests == ["GET"]
    assert code == 0
    assert "For new threads" in lines
    assert lines[-1] == TOTAL_ONE
    assert any("prompt alias/same_note would become same_note" in line for line in lines)
    assert all("private-marker" not in line for line in lines)


UNRELATED = "https://unrelated.example/mcp"
RESTORE = "daimon cutover swap-server --restore "


@dataclass
class Host:
    """The provider's agent store, reached the way the command reaches it."""

    state: FakeMAState
    fail: tuple[str, str] | None = None
    """An agent and how its next update fails: `refused` before it lands, `lost` after, `edited`
    because someone changed the agent first, `ignored` with a good answer and no change."""
    on_list: Callable[[], Awaitable[None]] | None = None
    updates: list[str] = field(default_factory=list[str])

    async def serve(self, request: httpx.Request) -> httpx.Response:
        # What an agent was before says nothing about the server that is leaving.
        assert "version" not in request.url.params
        agent = request.url.path.removeprefix("/v1/agents/")
        if request.method == "GET" and request.url.path == "/v1/agents" and self.on_list:
            act, self.on_list = self.on_list, None
            await act()
        if request.method != "POST":
            return make_fake_ma_handler(self.state)(request)
        if self.fail == (agent, "edited"):
            held = self.state.agents[agent]
            self.state.agents[agent] = {**held, "version": 4, "system": "Edited."}
        if json_body(request)["version"] != self.state.agents[agent]["version"]:
            return httpx.Response(409, json={"error": {"message": "private-marker"}})
        if self.fail == (agent, "refused"):
            return httpx.Response(500, json={"error": {"message": "private-marker"}})
        if self.fail == (agent, "ignored"):
            return httpx.Response(200, json=self.state.agents[agent])
        reply = make_fake_ma_handler(self.state)(request)
        self.updates.append(agent)
        if self.fail == (agent, "lost"):
            raise httpx.ReadError("private-marker")
        return reply


@dataclass
class Swap:
    """One workspace whose two agents use the old servers, and the real command on it."""

    session: AsyncSession
    tenant: TenantRow
    host: Host
    folder: Path
    role: str | None = None
    """The database role the command runs as, when not the tests' own."""

    async def once(self, *args: str) -> tuple[int, str]:
        engine = (await self.session.connection()).engine
        await self.session.rollback()
        deployment = Settings.model_validate(
            {
                "defaults_root": self.folder,
                "database": {"url": "postgresql+asyncpg://example.invalid/example"},
                "cli": {"local_user": "operator"},
                "mcp": {"public_url": PUBLIC},
                "mcp_identity": {
                    "servers": [_receiver(self.tenant).model_dump(mode="json"), *OLD_SERVERS]
                },
            }
        )
        loop = asyncio.get_running_loop()

        def run(coro: Coroutine[Any, Any, None]) -> None:
            asyncio.run_coroutine_threadsafe(coro, loop).result()

        @asynccontextmanager
        async def runtime() -> AsyncIterator[CliRuntime]:
            serve = cast(Callable[[httpx.Request], httpx.Response], self.host.serve)
            async with (
                build_runtime(deployment, engine=engine) as rt,
                build_no_retry_anthropic(serve) as client,
            ):
                yield replace(rt, anthropic=client)

        def as_role(connection: Connection) -> None:
            connection.exec_driver_sql(f'SET LOCAL ROLE "{self.role}"')

        if self.role:
            event.listen(engine.sync_engine, "begin", as_role)
        try:
            result = await asyncio.to_thread(
                CliRunner().invoke,
                cutover.cutover_app,
                ["swap-server", *args],
                obj=cutover.SwapHost(runtime, run),
            )
        finally:
            if self.role:
                event.remove(engine.sync_engine, "begin", as_role)
        assert "private-marker" not in result.output
        assert "https://" not in result.output
        return result.exit_code, result.output

    async def command(self, *args: str) -> tuple[int, str]:
        """Run it. Other test workers share this database, and their locks count as a running
        process: that refusal writes nothing, so ask again."""
        for _ in range(100):
            code, output = await self.once(*args)
            if "process lock" not in output:
                return code, output
            await asyncio.sleep(0.05)
        raise AssertionError("another worker kept its lock")

    async def apply(self) -> tuple[int, str]:
        names = ["--names", str(self.folder / "names.json")]
        return await self.command(
            "--from", "source", "--from", "archive", "--to", "destination", *names
        )

    async def rules(self, url: str = DESTINATION) -> tuple[Saved, ...]:
        rows = await store.list_stored_rules(self.session, tenant_id=self.tenant.id)
        await self.session.rollback()
        return tuple(_saved(row) for row in rows if row.server_url == url)

    async def history(self) -> int:
        count = await self.session.scalar(text("SELECT count(*) FROM agent_tool_rule_history"))
        await self.session.rollback()
        return count or 0

    def copies(self) -> list[Path]:
        return sorted(self.folder.glob("swap-server-*.json"))

    def servers(self, agent: str) -> dict[str, str]:
        held = cast(list[dict[str, str]], self.host.state.agents[agent]["mcp_servers"])
        return {server["name"]: server["url"] for server in held}


def _toolset(
    server: str, *, default: bool = True, ask: bool = False, **tools: bool
) -> dict[str, object]:
    policy = {"type": "always_ask" if ask else "always_allow"}
    return {
        "type": "mcp_toolset",
        "mcp_server_name": server,
        "default_config": {"enabled": default, "permission_policy": policy},
        "configs": [
            {"name": name, "enabled": on, "permission_policy": policy} for name, on in tools.items()
        ],
    }


@pytest.fixture
async def swap(
    db_session: AsyncSession,
    migrated_rules: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Swap:
    monkeypatch.chdir(tmp_path)
    tenant = await make_tenant(db_session)
    await _attach(db_session, tenant)
    await db_session.commit()
    doc = NAMES.document()
    doc["servers"] = {"source": "Use the new server.", "archive": "Use the new server."}
    (tmp_path / "names.json").write_text(json.dumps(doc), encoding="utf-8")
    (tmp_path / "config.yaml").write_text("agent_name: agent-one\n", encoding="utf-8")
    result = Swap(db_session, tenant, Host(FakeMAState()), tmp_path)
    _seed(result, "agent-one", {"source": SOURCE, "archive": OTHER, "wiki": UNRELATED})
    _seed(result, "agent-two", {"source": SOURCE})
    return result


def _seed(
    swap: Swap, agent: str, servers: dict[str, str], *toolsets: dict[str, object], version: int = 3
) -> None:
    configured = {str(entry["mcp_server_name"]): entry for entry in toolsets}
    held = ma_agent(
        id=agent,
        name=agent,
        version=version,
        system="private-marker send_note then source/same_note.",
        metadata=tenant_metadata(swap.tenant.id, agent),
        mcp_servers=[{"type": "url", "name": name, "url": url} for name, url in servers.items()],
        tools=[
            {
                "type": "agent_toolset_20260401",
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
                "configs": [],
            },
            *(configured.get(name, _toolset(name)) for name in servers),
        ],
    ).model_dump(mode="json")
    swap.host.state.agents[agent] = held


@pytest.mark.fresh_schema
async def test_apply_moves_every_agent_and_a_second_run_changes_nothing(swap: Swap) -> None:
    rows = (
        SEND_ASK,
        Saved("archive/show_files", "allow", OTHER, scope="chat_and_routines"),
        Saved("source/look_note", "deny", room="room-one", agent="agent-two"),
    )
    for row in rows:
        await _save(swap.session, swap.tenant, row)
    await swap.session.commit()
    before = json.loads(json.dumps(swap.host.state.agents))

    code, output = await swap.apply()

    assert code == 0, output
    assert output.splitlines()[-1] == "Done. No agent and no rule is left to move."
    assert await swap.rules() == (
        Saved("destination/post_note", "ask", DESTINATION),
        Saved("destination/show_files", "allow", DESTINATION, scope="chat_and_routines"),
        Saved("destination/look_note", "deny", DESTINATION, "room-one", "agent-two"),
    )
    assert (await swap.rules(SOURCE), await swap.rules(OTHER)) == ((rows[0], rows[2]), (rows[1],))
    assert (swap.servers("agent-one"), swap.servers("agent-two")) == ({"wiki": UNRELATED}, {})
    for agent, kept in {"agent-one": [0, 3], "agent-two": [0]}.items():
        now = swap.host.state.agents[agent]
        assert now["system"] == "private-marker post_note then same_note."
        assert now["tools"] == [before[agent]["tools"][index] for index in kept]
        assert (now["version"], now["metadata"]) == (4, before[agent]["metadata"])

    (copy,) = swap.copies()
    assert RESTORE + str(copy) in output.replace("\n", "")
    assert copy.stat().st_mode & 0o777 == 0o600
    saved = json.loads(copy.read_text(encoding="utf-8"))
    assert saved["tenant"] == str(swap.tenant.id)
    for entry in saved["agents"]:
        held = before[entry["id"]]
        assert entry["version"] == held["version"]
        assert entry["before"] == {key: held[key] for key in ("system", "mcp_servers", "tools")}

    history = await swap.history()
    code, output = await swap.apply()
    assert (code, output.splitlines()[-1]) == (0, "Nothing is left to move. Nothing was written.")
    assert swap.host.updates == ["agent-one", "agent-two"]
    assert (await swap.history(), swap.copies()) == (history, [copy])


OFF = tuple(
    Saved(f"destination/{tool}", "deny", DESTINATION)
    for tool in ("look_note", "post_note", "confirm_note", "same_note", "show_files")
)
ONLY = _toolset("archive", default=False)
"""An old server with nothing switched on."""
CARRIED: dict[str, tuple[tuple[dict[str, object], ...], tuple[Saved, ...], tuple[Saved, ...]]] = {
    "allow": (
        (),
        (Saved("source/send_note", "allow", scope="chat_and_routines"),),
        (Saved("destination/post_note", "allow", DESTINATION, scope="chat_and_routines"),),
    ),
    "ask-over-allow": (
        (),
        (Saved("source/send_note", "allow"), Saved("archive/push_note", "ask", OTHER)),
        (Saved("destination/post_note", "ask", DESTINATION),),
    ),
    "deny-over-ask": (
        (),
        (SEND_ASK, Saved("archive/push_note", "deny", OTHER)),
        (OCCUPIED_DENY,),
    ),
    "narrower-scope": (
        (),
        (
            Saved("source/send_note", "allow", scope="chat_and_routines"),
            Saved("archive/push_note", "allow", OTHER),
        ),
        (Saved("destination/post_note", "allow", DESTINATION),),
    ),
    "looser-rule-already-there": (
        (),
        (SEND_DENY, OCCUPIED_ALLOW),
        (Saved("destination/post_note", "deny", DESTINATION, revision=3),),
    ),
    "switched-off": ((_toolset("source", look_note=False),), (), OFF[:1]),
    "gone-off": ((_toolset("source", erase_note=False),), (), ()),
    "switched-off-over-allow": (
        (_toolset("source", send_note=False),),
        (Saved("source/send_note", "allow"),),
        OFF[1:2],
    ),
    "default-off": (
        (_toolset("source", default=False, look_note=True, same_note=True), ONLY),
        (),
        (OFF[1], OFF[2], OFF[4]),
    ),
    # post_note does what send_note and push_note did: on when either server has either on.
    "default-off-split": (
        (
            _toolset("source", default=False, send_note=True, look_note=True),
            _toolset("archive", default=False, push_note=True),
        ),
        (),
        OFF[2:],
    ),
    "default-off-split-one-off": (
        (
            _toolset("source", default=False, send_note=True, look_note=True),
            _toolset("archive", default=False, push_note=False),
        ),
        (),
        OFF[1:],
    ),
    "default-off-on-elsewhere": (
        (
            _toolset("source", default=False, look_note=True, same_note=True),
            _toolset("archive", default=False, compute_list_files=True),
        ),
        (),
        OFF[1:3],
    ),
    # The host writes this setting itself for every session, so it never held anything back.
    "provider-asks": ((_toolset("source", ask=True, send_note=True),), (), ()),
}


@pytest.mark.fresh_schema
@pytest.mark.parametrize("case", CARRIED)
async def test_apply_keeps_each_allowance_and_restriction(swap: Swap, case: str) -> None:
    toolsets, rows, expected = CARRIED[case]
    _seed(swap, "agent-one", {"source": SOURCE, "archive": OTHER}, *toolsets)
    for row in rows:
        await _save(swap.session, swap.tenant, row)
    await swap.session.commit()

    code, output = await swap.apply()

    assert code == 0, output
    if case == "gone-off":
        assert "The plan:" in output
        assert output.splitlines().count(GONE_OFF_NOTE) == 1
        assert "Would move 0 + already saved 0 + left 0 = 0 source rows" in output
    assert sorted(await swap.rules(), key=repr) == sorted(expected, key=repr)
    assert swap.servers("agent-one") == {}


@pytest.mark.fresh_schema
@pytest.mark.parametrize("failure", ["refused", "lost"])
@pytest.mark.parametrize("agent", ["agent-one", "agent-two"])
async def test_a_run_that_stops_says_so_and_the_next_one_finishes(
    swap: Swap, agent: str, failure: str
) -> None:
    await _save(swap.session, swap.tenant, SEND_ASK)
    await swap.session.commit()
    before = json.loads(json.dumps(swap.host.state.agents))
    swap.host.fail = (agent, failure)

    code, output = await swap.apply()

    assert code == 1
    assert f"Stopped at {agent}" in output
    assert "Nothing was written" not in output
    assert "Done." not in output
    # Every rule is there before the first agent changes.
    assert await swap.rules() == (OCCUPIED_ASK_NEW,)
    moved = ["agent-one"] if agent == "agent-two" else []
    landed = [*moved, *([agent] if failure == "lost" else [])]
    assert swap.host.updates == landed
    for name in before:
        assert (swap.host.state.agents[name] == before[name]) is (name not in landed)
    history = await swap.history()

    swap.host.fail = None
    code, output = await swap.apply()

    assert code == 0, output
    assert sorted(swap.host.updates) == ["agent-one", "agent-two"]
    assert (await swap.rules(), await swap.history()) == ((OCCUPIED_ASK_NEW,), history)
    assert [swap.servers(name) for name in before] == [{"wiki": UNRELATED}, {}]

    for copy in swap.copies():
        code, output = await swap.command("--restore", str(copy))
        assert code == 0, output
    for name, held in before.items():
        assert {**swap.host.state.agents[name], "version": 3} == held


@pytest.mark.fresh_schema
async def test_a_rule_changed_since_the_plan_stops_before_any_agent(swap: Swap) -> None:
    for row in (Saved("source/look_note", "deny"), SEND_DENY, OCCUPIED_ALLOW):
        await _save(swap.session, swap.tenant, row)
    await swap.session.commit()
    engine = (await swap.session.connection()).engine
    await swap.session.rollback()

    async def change() -> None:
        async with async_sessionmaker(engine).begin() as other:
            await store.set_rule(
                other,
                tenant_id=swap.tenant.id,
                agent_id="agent-one",
                agent_name="agent-one",
                tool_key=OCCUPIED_ALLOW.key,
                server_url=DESTINATION,
                rule="ask",
                set_by="admin",
                actor=ADMIN,
            )

    swap.host.on_list = change
    code, output = await swap.apply()

    assert code == 1
    assert "Could not save the rules (StaleAgentToolRule). No agent was changed." in output
    # One transaction: the first rule went back with the second.
    assert await swap.rules() == (Saved("destination/post_note", "ask", DESTINATION, revision=3),)
    assert not swap.host.updates


@pytest.mark.fresh_schema
async def test_an_agent_the_provider_did_not_change_is_not_called_done(swap: Swap) -> None:
    swap.host.fail = ("agent-two", "ignored")
    code, output = await swap.apply()
    assert code == 1
    assert "Agent agent-two (agent-two) v3 would move source to destination" in output
    assert output.splitlines()[-1].startswith("The move is not finished.")


@pytest.mark.fresh_schema
@pytest.mark.parametrize("why", ["no-new-name", "deny", "ask"])
async def test_a_plan_that_needs_a_person_is_not_applied(swap: Swap, why: str) -> None:
    rows = (SEND_ASK, Saved("source/erase_note", "deny"))
    if why != "no-new-name":
        # The workspace's Space holds this agent's rules, and they do not reach Space north.
        await _claim(swap.session, swap.tenant)
        rows = (SEND_DENY if why == "deny" else SEND_ASK,)
    for row in rows:
        await _save(swap.session, swap.tenant, row)
    await swap.session.commit()
    code, output = await swap.apply()
    assert code == 1
    assert (_dropped(why, "other rooms in Space north") in output) is (why != "no-new-name")
    assert output.splitlines()[-1].endswith("Nothing was written.")
    assert (await swap.rules(), swap.host.updates, swap.copies()) == ((), [], [])


@pytest.mark.fresh_schema
async def test_no_agent_changes_without_its_saved_copy(swap: Swap) -> None:
    await _save(swap.session, swap.tenant, SEND_ASK)
    await swap.session.commit()
    swap.folder.chmod(0o500)
    try:
        code, output = await swap.apply()
    finally:
        swap.folder.chmod(0o700)
    assert code == 1
    assert "Could not save a copy of the agents" in output
    assert (await swap.rules(), swap.host.updates) == ((), [])


async def _fence_long_jobs(engine: AsyncEngine) -> str:
    """Show each workspace's jobs to that workspace only (migration `0147_long_jobs`), to a role
    without the right to pass by it, as in production."""
    role = "swap_" + uuid.uuid4().hex
    async with engine.begin() as connection:
        schema = await connection.scalar(text("SELECT current_schema()"))
        fence = "NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"
        for statement in (
            f'CREATE ROLE "{role}" NOLOGIN NOSUPERUSER NOBYPASSRLS',
            f'GRANT USAGE ON SCHEMA "{schema}" TO "{role}"',
            f'GRANT ALL ON ALL TABLES IN SCHEMA "{schema}" TO "{role}"',
            f'GRANT ALL ON ALL SEQUENCES IN SCHEMA "{schema}" TO "{role}"',
            "ALTER TABLE long_job ENABLE ROW LEVEL SECURITY",
            "ALTER TABLE long_job FORCE ROW LEVEL SECURITY",
            f"CREATE POLICY tenant_scope ON long_job USING (tenant_id = {fence})",
        ):
            await connection.execute(text(statement))
    return role


async def _running(swap: Swap, what: str) -> None:
    now = datetime.now(UTC)
    held = swap.tenant
    if what == "long job of another workspace":
        held = await make_tenant(swap.session, workspace_id="another-workspace")
    tenant = held.id
    lease_time = now + timedelta(minutes=-5 if what.startswith("ended") else 5)
    if "conversation" in what:
        channel = ChannelRef(tenant_id=str(tenant), platform="discord", channel_id=ROOM)

        async def lease_clock(_session: AsyncSession) -> datetime:
            return lease_time - timedelta(minutes=5)

        await mux_state.acquire_lease(
            swap.session,
            Slot(thread=ThreadRef(channel=channel, thread_id="thread")),
            holder="worker",
            turn_id="turn",
            clock=lease_clock,
            ttl=timedelta(minutes=5),
        )
    if "long job" in what:
        account = await make_account(swap.session, tenant=held)
        await set_feature_value(
            swap.session,
            tenant_id=tenant,
            target=FeatureTarget("workspace"),
            key="long_jobs",
            value="on",
            set_by=None,
            surface="cli",
        )
        await long_jobs.register(
            swap.session,
            LongJob(
                id=uuid.uuid4(),
                tenant_id=tenant,
                owner_account_id=account.id,
                owner_external_user_id="100",
                agent_id="agent-one",
                agent_name="agent-one",
                agent_version=1,
                environment_id="env",
                environment_updated_at=now,
                platform="discord",
                parent_channel_id=ROOM,
                thread_id="thread",
                parent_session_id="session",
                tool_use_id="use",
                command="true",
                title="job",
                deadline_minutes=5,
                max_usd=Decimal("1"),
                state="running",
                version=1,
                lease_owner="worker",
                lease_expires_at=lease_time,
                created_at=now,
            ),
            ceilings=LongJobsSettings(),
        )
    if what == "ended routine":
        # Its run never finished: it reads the same as one that is still running.
        routine = await make_routine(swap.session, tenant=swap.tenant)
        await swap.session.execute(
            text("UPDATE routines SET last_fired_at = now() WHERE id = :id"), {"id": routine.id}
        )
    await swap.session.commit()


@pytest.mark.fresh_schema
@pytest.mark.parametrize(
    "what",
    ["process lock", "conversation", "long job", "long job of another workspace"]
    + ["ended conversation", "ended long job", "ended routine"],
)
async def test_apply_and_restore_wait_until_everything_is_stopped(swap: Swap, what: str) -> None:
    await _save(swap.session, swap.tenant, SEND_ASK)
    await _running(swap, what)
    engine = (await swap.session.connection()).engine
    await swap.session.rollback()
    ended = what.startswith("ended")
    if ended:
        assert (await swap.apply())[0] == 0
        return
    if what == "long job of another workspace":
        what = "long job"
        swap.role = await _fence_long_jobs(engine)

    copy = str(swap.folder / "absent.json")
    try:
        async with engine.connect() as process:
            if what == "process lock":
                key = {"key": uuid.uuid4().int >> 65}
                await process.execute(text("SELECT pg_advisory_lock(:key)"), key)
                await process.commit()
                # Straight to the command: the lock this test holds is the refusal it expects.
                runs = [await swap.once("--from", "source", "--from", "archive",
                    "--to", "destination", "--names", str(swap.folder / "names.json"))]  # fmt: skip
                runs.append(await swap.once("--restore", copy))
                await process.execute(text("SELECT pg_advisory_unlock(:key)"), key)
                await process.commit()
            else:
                runs = [await swap.apply(), await swap.command("--restore", copy)]
    finally:
        if swap.role:
            async with engine.begin() as connection:
                await connection.execute(text(f'DROP OWNED BY "{swap.role}"'))
                await connection.execute(text(f'DROP ROLE "{swap.role}"'))
    for code, output in runs:
        assert code == 1
        assert f"1 {what}" in output or (what == "process lock" and what in output)
        assert output.splitlines()[-1].endswith("Nothing was written.")
    assert (await swap.rules(), swap.host.updates, swap.copies()) == ((), [], [])


@pytest.mark.fresh_schema
async def test_restore_leaves_an_agent_edited_since_and_finishes_the_rest(swap: Swap) -> None:
    before = json.loads(json.dumps(swap.host.state.agents))
    assert (await swap.apply())[0] == 0
    (copy,) = swap.copies()
    edited = {**swap.host.state.agents["agent-one"], "version": 5, "description": "Edited."}
    swap.host.state.agents["agent-one"] = edited

    code, output = await swap.command("--restore", str(copy))

    assert code == 1
    assert "agent-one (agent-one) was changed after the move and stays as it is" in output
    assert "If a later move saved a newer file, use that one." in output
    assert swap.host.state.agents["agent-one"] == edited
    assert {**swap.host.state.agents["agent-two"], "version": 3} == before["agent-two"]

    # The agents this run put back are left alone by the next one.
    updates = list(swap.host.updates)
    code, output = await swap.command("--restore", str(copy))
    assert (code, swap.host.updates) == (1, updates)
    assert "agent-two (agent-two) is back as it was" in output


@pytest.mark.fresh_schema
async def test_restore_does_not_undo_an_edit_that_beat_the_move(swap: Swap) -> None:
    swap.host.fail = ("agent-one", "edited")
    code, output = await swap.apply()
    assert code == 1
    assert "Stopped at agent-one" in output
    (copy,) = swap.copies()
    code, output = await swap.command("--restore", str(copy))
    assert code == 1
    assert "agent-one (agent-one) was changed after the move and stays as it is" in output
    assert swap.host.state.agents["agent-one"]["system"] == "Edited."


@pytest.mark.parametrize(
    "case",
    ["nothing", "duplicate", "two-targets", "unknown-source", "same", "restore-and-names"],
)
def test_swap_usage(case: str, tmp_path: Path) -> None:
    opened: list[str] = []

    @asynccontextmanager
    async def refuse() -> AsyncIterator[CliRuntime]:
        opened.append("runtime")
        raise AssertionError("opened runtime")
        yield  # pragma: no cover

    def refuse_run(coro: Coroutine[Any, Any, None]) -> None:
        opened.append("runner")
        coro.close()
        raise AssertionError("started command")

    path = tmp_path / "names.json"
    path.write_text(json.dumps(NAMES.document()), encoding="utf-8")
    target = "source" if case == "same" else "destination"
    args = ["swap-server", "--from", "source", "--to", target, "--names", str(path)]
    if case == "nothing":
        args = ["swap-server", "--dry-run"]
    if case == "restore-and-names":
        args = ["swap-server", "--restore", str(path), "--names", str(path)]
    if case == "duplicate":
        args += ["--from", "source"]
    if case == "two-targets":
        args += ["--to=destination"]
    if case == "unknown-source":
        args += ["--from", "absent"]
    result = CliRunner(env={"COLUMNS": "200"}).invoke(
        cutover.cutover_app,
        args,
        obj=cutover.SwapHost(refuse, refuse_run),
    )
    assert not opened
    assert result.exit_code == 2
    expected = {
        "nothing": "Give --from, --to and --names",
        "restore-and-names": "Give --restore on its own",
        "duplicate": "Name each old server once",
        "two-targets": "Give one destination",
        "unknown-source": "List each old server in the names file",
        "same": "Give one destination",
    }
    assert expected[case] in click.unstyle(result.output)


@pytest.mark.parametrize(
    ("provider", "allowlist", "required"),
    [("anthropic", False, False), ("openai", True, True), ("gemini", True, False)],
)
def test_swap_reads_the_connection_settings_the_model_profile_declares(
    provider: Provider, allowlist: bool, required: bool
) -> None:
    policy: dict[str, object] = {"allowed_tools": ["send_note"], "required": True}
    connection = MCPConnection.model_validate(
        {"name": "source", "url": SOURCE, "tool_policy": policy}
    )
    spec = AgentSpec(
        name="a", model=ModelRef(provider=provider, id="example"), mcp_servers=(connection,)
    )
    ref = ResourceRef(id="a", kind="agent", provider=provider, account_scope_id="scope")
    record = Agent(ref=ref, revision=Revision(local=1), spec=spec, created_at=datetime.now(UTC))
    alias = _plan_alias(
        who="A", name="source", url=SOURCE, source=True, destination=False, tools=(), record=record
    )
    lines = set(alias.lines)
    assert ("A connection source has a tool allowlist" in lines) is allowlist
    assert ("A connection source required True" in lines) is required
    assert ("A connection source has unsupported provider settings" in lines) is not required
    # Only a provider whose MCP tool carries the settings lets the connection be the toolset.
    assert ("A expected one toolset for source" in lines) is not allowlist
    assert bool(alias.permissions) is allowlist


async def test_swap_empty_sources(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    with pytest.raises(ValueError, match=r"^Choose at least one source address\.$"):
        await read_swap_report(
            db_session,
            tenant_id=tenant.id,
            agents=_agents(tenant),
            source_url=(),
            destination=_receiver(tenant),
            public_url=PUBLIC,
            names=NAMES,
        )
