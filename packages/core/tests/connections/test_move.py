"""Servers in agents' definitions become connections of the people who could ask those agents:
nobody loses a tool, a key or a sign-in, and nobody new can use or change anything."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from functools import partial
from unittest.mock import AsyncMock

import httpx
import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core._models import Routine, Tenant
from daimon.core.agent_mcp_credentials import resolve_agent_mcp_credentials
from daimon.core.authz import Subject
from daimon.core.call_place import CallPlace
from daimon.core.config import McpIdentitySettings, McpSettings, TeamsSettings
from daimon.core.connections import calls, chat_cards, declared, move, move_sweep, moved, review
from daimon.core.connections.agent_use import owner_turn
from daimon.core.connections.deps import build
from daimon.core.connections.model import Person, Reach, Refused
from daimon.core.connections.upstream import NeedsSignIn, plan_upstream
from daimon.core.defaults.metadata import MA_METADATA_KEY_ISOLATED
from daimon.core.defaults.reconcile_agents import reconcile_agent
from daimon.core.defaults.report import Action
from daimon.core.github_credentials import decrypt_token, encrypt_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import relay_url
from daimon.core.mux_backend import resource_scope
from daimon.core.posted_controls import PostedCard
from daimon.core.scope import TenantScopeRef
from daimon.core.specs import AgentSpec
from daimon.core.stores import (
    agent_backends,
    agent_owners,
    agent_tool_rules,
    connection_moves,
    connection_openings,
    connector_tokens,
    credential_requests,
    mcp_oauth_flows,
)
from daimon.core.stores import connections as store
from daimon.core.stores.access_policy import lock_access_policy
from daimon.core.stores.accounts import set_role
from daimon.core.stores.connection_openings import Channel
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Platform, Role
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.crypto import make_fernet
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_routine,
    make_tenant,
)
from daimon.testing.ma_models import ma_agent
from daimon.testing.room_readers import HOME, Rooms
from daimon.testing.shared_helpers import settings as make_settings
from daimon.testing.stored_rows import mark_flow_completed, upsert_credential
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec as RecordSpec
from mux.contracts.resources import MCPConnection, ToolSpec
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from pydantic import HttpUrl, JsonValue, SecretStr
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .conftest import AGENT_ID, NOW

URL = "https://docs.example.com/mcp"
RUN = {"enabled": True, "permission_policy": {"type": "always_allow"}}
ASK = {"enabled": True, "permission_policy": {"type": "always_ask"}}
OFF = {**ASK, "enabled": False}
FERNET = make_fernet()
PEOPLE = ("101", "102")


async def _public(_host: str, _port: int) -> str:
    return "93.184.216.34"


@dataclass
class Install:
    """Two people, agents that hold outside servers, and those servers."""

    sessions: async_sessionmaker[AsyncSession]
    platform: Platform = "discord"
    now: datetime = NOW
    state: FakeMAState = field(default_factory=FakeMAState)
    tools: list[str] = field(default_factory=lambda: ["search", "delete", "wipe"])
    refuses: int | None = None
    """The status the outside server answers with instead."""
    down: bool = False
    asked_with: list[str | None] = field(default_factory=list[str | None])
    asked_provider: set[str] = field(default_factory=set[str])
    """What the provider was asked about: the first part of each path."""
    on_update: Callable[[], httpx.Response | None] = lambda: None
    """What happens as the provider is asked to change the definition."""
    before_update: Callable[[], Awaitable[object]] | None = None
    """What runs once before that."""

    rooms: Rooms | None = None
    """Who reads which channel; without it there are none."""

    async def start(self) -> Install:
        async with self.sessions.begin() as session:
            tenant = await make_tenant(session, platform=self.platform)
            self.tenant, self.tenant_id = tenant, tenant.id
            # The agent answers wherever no channel is kept to another one.
            await set_fields(
                session,
                scope=TenantScopeRef(tenant_id=tenant.id),
                tenant_id=tenant.id,
                agent_name=AGENT_ID,
            )
            self.people: list[Person] = []
            for name in PEOPLE:
                account = await make_account(session, tenant=tenant)
                await make_platform_principal(
                    session,
                    platform=self.platform,
                    external_id=name,
                    tenant=tenant,
                    account=account,
                )
                self.people.append(Person(tenant.id, account.id, self.platform, name))
        await self.open_workspace()
        fake = make_fake_ma_handler(self.state)

        async def provider(request: httpx.Request) -> httpx.Response:
            self.asked_provider.add(request.url.path.split("/")[2])
            if request.method == "POST":
                if (before := self.before_update) is not None:
                    self.before_update = None
                    await before()
                if (answer := self.on_update()) is not None:
                    return answer
                agent = self.state.agents.get(request.url.path.rpartition("/")[2])
                if agent and agent["version"] != json.loads(request.content)["version"]:
                    error = {"type": "conflict_error", "message": "the agent changed"}
                    return httpx.Response(409, json={"type": "error", "error": error})
            return fake(request)

        settings = make_settings().model_copy(
            update={
                "mcp": McpSettings(public_url=HttpUrl("https://daimon.example.com/mcp")),
                "teams": TeamsSettings(
                    client_id="bot", client_secret=SecretStr("s"), tenant_id=HOME
                ),
            }
        )
        self.deps = build(
            sessions=self.sessions,
            client=build_fake_anthropic(provider),  # type: ignore[arg-type]  # httpx awaits it
            fernet=FERNET,
            settings=settings,
            clock=lambda: self.now,
        )
        object.__setattr__(self.deps.upstream, "resolve", _public)
        object.__setattr__(self.deps.upstream, "wire", httpx.MockTransport(self.serve))
        return self

    async def open_workspace(self) -> None:
        async with self.sessions.begin() as session:
            await session.execute(
                update(Tenant).values(servers_open_until=self.now + timedelta(days=7))
            )

    async def serve(self, request: httpx.Request) -> httpx.Response:
        if self.down:
            raise httpx.ConnectError("no answer")
        if self.rooms is not None and (answer := self.rooms.answer(request)) is not None:
            return answer
        if request.method == "GET":
            return httpx.Response(404)
        self.asked_with.append(request.headers.get("authorization"))
        if self.refuses is not None:
            return httpx.Response(self.refuses)
        message = json.loads(request.content)
        if message["method"] == "notifications/initialized":
            return httpx.Response(202)
        listed = [{"name": tool, "inputSchema": {"type": "object"}} for tool in self.tools]
        result = {"tools": listed} if message["method"] == "tools/list" else {}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})

    def agent(
        self,
        agent_id: str = AGENT_ID,
        *,
        name: str = "docs",
        url: str = URL,
        default: dict[str, object] = RUN,
        tools: dict[str, dict[str, object]] | None = None,
    ) -> None:
        configs = [{"name": tool, **config} for tool, config in (tools or {}).items()]
        toolset = {
            "type": "mcp_toolset",
            "mcp_server_name": name,
            "default_config": default,
            "configs": configs,
        }
        agent = ma_agent(
            id=agent_id,
            name=agent_id,
            tenant_id=self.tenant_id,
            mcp_servers=[{"type": "url", "name": name, "url": url}],
            tools=[
                {"type": "agent_toolset_20260401", "default_config": RUN, "configs": []},
                toolset,
            ],
        )
        self.state.agents[agent_id] = agent.model_dump(mode="json")

    def ours(self, agent_id: str = AGENT_ID) -> uuid.UUID:
        return derive_agent_uuid(tenant_id=self.tenant_id, ma_agent_id=agent_id)

    async def key(self, plaintext: str, agent_id: str = AGENT_ID, url: str = URL) -> None:
        async with self.sessions.begin() as session:
            await upsert_credential(
                session,
                tenant_id=self.tenant_id,
                agent_id=self.ours(agent_id),
                mcp_server_url=url,
                encrypted_token=encrypt_token(FERNET, plaintext),
            )

    async def own(self, person: Person, agent_id: str = AGENT_ID) -> None:
        async with self.sessions.begin() as session:
            await connector_tokens.upsert_connector_token(
                session,
                tenant_id=self.tenant_id,
                account_id=person.account_id,
                agent_id=self.ours(agent_id),
                server_url=URL,
                access_token_encrypted=encrypt_token(FERNET, f"{person.platform_user_id} access"),
                refresh_token_encrypted=encrypt_token(FERNET, "refresh"),
                token_endpoint="https://docs.example.com/token",
                client_id="daimon",
                client_secret_encrypted=None,
                token_endpoint_auth_method="none",
                scope=None,
                resource=None,
                expires_at=None,
                refresh_owner="daimon",
                now=self.now,
            )

    async def signed_in(self, person: Person) -> None:
        """A sign-in made before Daimon kept its own: only the provider holds it."""
        state = uuid.uuid4().hex
        async with self.sessions.begin() as session:
            asked = await credential_requests.create_credential_request(
                session,
                token=state,
                kind="mcp_oauth",
                tenant_id=self.tenant_id,
                agent_id=self.ours(),
                account_id=person.account_id,
                target="docs",
                mcp_server_url=URL,
                requester_platform_user_id=person.platform_user_id,
                channel_id="c-1",
                expires_at=self.now,
                idempotency_key=uuid.uuid4(),
                target_ma_agent_id=AGENT_ID,
                target_name="helper",
                requested_work=None,
            )
            await mcp_oauth_flows.create_flow(
                session,
                state=state,
                request_token=asked.token,
                tenant_id=self.tenant_id,
                account_id=person.account_id,
                agent_id=self.ours(),
                server_name="docs",
                mcp_server_url=URL,
                redirect_uri="https://daimon.example.com/callback",
                code_verifier="v",
                expires_at=self.now,
            )
            await mark_flow_completed(session, state=state, now=self.now)

    async def owns(self, person: Person, agent_id: str = AGENT_ID) -> None:
        async with self.sessions.begin() as session:
            await agent_owners.set_owner(
                session,
                tenant_id=self.tenant_id,
                agent_id=self.ours(agent_id),
                owner_account_id=person.account_id,
                source="created",
            )

    async def on_relay(self, agent_id: str = AGENT_ID) -> None:
        async with self.sessions.begin() as session:
            await agent_backends.put_revision(
                session,
                tenant_id=self.tenant_id,
                agent_id=self.ours(agent_id),
                local=1,
                backend="openai",
                digest="d",
                previous_local=None,
                agent_name=agent_id,
                preview_digest="p",
            )

    async def start_move(self) -> None:
        """What the operator's command does before it sweeps."""
        async with self.sessions.begin() as session:
            await connection_moves.start(session, self.now + move.APPROVE_FOR, [self.tenant_id])

    async def sweep(self) -> bool | None:
        """Whether nothing is left of what was started."""
        left = await move_sweep.sweep(self.deps, pace_s=0)
        return None if left is None else not left

    async def turn(self) -> BetaManagedAgentsAgent:
        """The agent a message in chat begins its turn on."""
        return await move.before_turn(
            BetaManagedAgentsAgent.model_validate(self.state.agents[AGENT_ID]),
            tenant_id=self.tenant_id,
            settings=self.deps.settings,
            sessions=self.sessions,
            client=self.deps.changes.client,
            fernet=FERNET,
        )

    async def held(self, agent_id: str = AGENT_ID) -> list[ConnectionRow]:
        """The connections the agent's servers became, each before the one of own sign-ins."""
        async with self.sessions() as session:
            rows = await connection_moves.list_moves(
                session, tenant_id=self.tenant_id, agent_id=agent_id
            )
            conns = {
                conn.id: conn
                for conn in await store.list_connections(session, tenant_id=self.tenant_id)
            }
        ids = [each for row in rows for each in (row.connection_id, row.own_connection_id)]
        return [conns[each] for each in ids if each is not None]

    async def levels(self, conn: ConnectionRow) -> dict[str, str | None]:
        async with self.sessions() as session:
            rows = await store.list_tools(session, tenant_id=self.tenant_id, connection_id=conn.id)
        return {row.name: row.level for row in rows}

    async def shared(self, conn: ConnectionRow) -> set[uuid.UUID | None]:
        """Its shares: the person, or None for everyone here."""
        async with self.sessions() as session:
            shares = await store.list_shares(session, tenant_id=self.tenant_id)
        return {s.person_id for s in shares if s.connection_id == conn.id}

    async def opened(self, conn: ConnectionRow) -> set[str]:
        """The channels people from outside read where it works."""
        async with self.sessions() as session:
            found = await connection_openings.list_channels(
                session, tenant_id=self.tenant_id, connection_id=conn.id
            )
        assert {channel.platform for channel in found} <= {self.platform}
        return {channel.channel_id for channel in found}

    def servers(self, agent_id: str = AGENT_ID) -> list[object]:
        agent = self.state.agents[agent_id]
        toolsets = [t for t in agent["tools"] if t["type"] == "mcp_toolset"]  # type: ignore[attr-defined]
        assert len(toolsets) == len(agent["mcp_servers"]), "a server goes with its tools"  # type: ignore[arg-type]
        return agent["mcp_servers"]  # type: ignore[return-value]


@pytest.fixture
async def install(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> Install:
    return await Install(committing_sessionmaker).start()


@pytest.fixture(params=["claude", "relay"])
async def provider(request: pytest.FixtureRequest, install: Install) -> str:
    if request.param == "relay":
        await install.on_relay()
    return request.param


async def test_a_key_moves_once_and_goes_back(install: Install, provider: str) -> None:
    install.agent(tools={"wipe": OFF, "delete": ASK})
    await install.key("s3cret")
    before = install.state.agents[AGENT_ID].copy()

    assert await install.sweep(), "nothing is left to do"
    first = await install.held()
    await install.sweep()

    assert await install.held() == first, "a second run changes nothing"
    [conn] = first
    assert conn.key_ciphertext is not None
    assert decrypt_token(FERNET, conn.key_ciphertext) == "s3cret", "the key is kept"
    assert (conn.sign_in, conn.key, await install.opened(conn)) == ("key", "docs", set())
    assert await install.shared(conn) == {None}, "everyone here could ask the agent"
    assert await install.levels(conn) == {"search": "full", "delete": "ask", "wipe": "none"}, (
        "each tool does what it did"
    )
    assert install.servers() == [], "the server left the definition"
    assert install.asked_provider == {"agents"}, (
        "a turn or an approval card in progress keeps its session's own servers and sign-ins"
    )
    assert install.asked_with[-1] == "Bearer s3cret"
    assert conn.preapproved, "nobody is asked for what they already had"

    [undone] = await move.undo(install.deps, install.tenant_id)
    assert (undone.back, undone.left, undone.new_keys) == (("docs",), (), ())
    after = install.state.agents[AGENT_ID]
    assert (after["mcp_servers"], after["tools"]) == (before["mcp_servers"], before["tools"])
    assert await install.shared(conn) == set(), "nobody keeps it beside the agent"
    assert await move.undo(install.deps, install.tenant_id) == [], "nothing is left to undo"

    await install.sweep()
    await install.turn()
    assert len(install.servers()) == 1, "it stays until an operator starts the move again"
    await install.start_move()
    await install.sweep()
    assert [c.id for c in await install.held()] == [conn.id], "the same connection again"
    assert await install.shared(conn) == {None}
    assert install.servers() == []


async def test_nothing_moves_until_an_operator_starts_it(install: Install) -> None:
    """A release alone changes nothing for anyone, however long it waits, but for the data
    servers, which this version reaches only as connections."""
    await _declare(install)
    install.agent("agent_1")
    install.agent()
    async with install.sessions.begin() as session:
        await connection_moves.hold(session, tenant_id=install.tenant_id)
    install.now = NOW + timedelta(days=30)
    assert await install.sweep(), "nothing was started"
    async with install.sessions() as session:
        assert await connection_moves.any_left(session, now=install.now), "looked at next hour"
    assert (await install.turn()).mcp_servers, "nor does a turn move it"
    assert len(install.servers()) == len(install.servers("agent_1")) == 1
    [ledger] = await install.held("agent_1")
    assert ledger.signed_server == "ledger" and await install.held() == []
    planned = await move_sweep.plan(install.deps, [install.tenant_id])
    assert {each.agent_name for each in planned} == {"agent_1", AGENT_ID}

    await install.start_move()
    assert await install.sweep() and install.servers() == []
    [conn] = await install.held()
    assert (await install.levels(conn))["search"] == "full", "its week counts from the start"


async def test_undo_ends_only_what_the_move_shared(install: Install) -> None:
    ana, ben = install.people
    agents = (AGENT_ID, "agent_2")
    for agent_id in agents:
        install.agent(agent_id)
    await install.sweep()
    [conn] = await install.held()
    ids = {"tenant_id": install.tenant_id, "connection_id": conn.id}
    async with install.sessions.begin() as session:
        for person in (ana, ben):
            await store.add_share(
                session,
                **ids,
                audience="person",
                person_id=person.account_id,
                requested_by=ana.account_id,
            )
        for channel_id, by_move in (("moved", True), ("admin", False)):
            channel = Channel(install.platform, channel_id)
            await connection_openings.open_in(session, **ids, channel=channel, by_move=by_move)
    theirs = {ana.account_id, ben.account_id}

    updates = 0

    def second_fails() -> httpx.Response | None:
        nonlocal updates
        updates += 1
        return httpx.Response(400, json={"type": "error"}) if updates > 1 else None

    install.on_update = second_fails
    assert sorted(each.failed for each in await move.undo(install.deps, install.tenant_id)) == [
        False,
        True,
    ]
    assert await install.shared(conn) == {None, *theirs}, "one agent still needs it"
    assert await install.opened(conn) == {"moved", "admin"}
    install.on_update = lambda: None
    for agent_id in agents:  # somebody added it by hand meanwhile
        install.agent(agent_id)
    [undone] = await move.undo(install.deps, install.tenant_id)
    assert undone.back == ("docs",) and [len(install.servers(each)) for each in agents] == [1, 1]
    [conn] = await install.held()
    assert (await install.shared(conn), await install.opened(conn)) == (theirs, {"admin"})


async def test_undo_during_a_move_leaves_the_agent_its_server(install: Install) -> None:
    """The undo comes when the move is written down and the definition not yet changed."""
    install.agent()
    undone: list[move.Undone] = []

    async def undo() -> None:
        undone.extend(await move.undo(install.deps, install.tenant_id))

    install.before_update = undo
    await install.sweep()
    assert [each.back for each in undone] == [("docs",)] and len(install.servers()) == 1


async def test_undo_just_before_a_move_is_written_down_stops_it(
    install: Install, db_engine: AsyncEngine
) -> None:
    install.agent()
    apart = sibling_nullpool_engine(db_engine)  # both sides here need the pool's two connections

    async def blocked(count: int) -> None:
        waiting = text(
            "SELECT count(*) FROM pg_stat_activity WHERE cardinality(pg_blocking_pids(pid)) > 0"
            " AND application_name = current_setting('application_name')"
        )
        async with asyncio.timeout(10):
            found = 0
            while found != count:
                await asyncio.sleep(0.01)
                async with apart.connect() as conn:
                    found = await conn.scalar(waiting)

    async with async_sessionmaker(apart).begin() as session:
        await lock_access_policy(session, tenant_id=install.tenant_id)
        undoing = asyncio.create_task(move.undo(install.deps, install.tenant_id))
        await blocked(1)
        moving = asyncio.create_task(move.move_agent(install.deps, install.tenant_id, AGENT_ID))
        await blocked(2)
    await asyncio.gather(undoing, moving)
    assert len(install.servers()) == 1 and await install.held() == []


@pytest.mark.parametrize("gone_id", [AGENT_ID, "agent_2"])
async def test_undo_of_an_agent_that_is_gone_ends_what_the_move_shared(
    install: Install, gone_id: str
) -> None:
    ana, ben = install.people
    agents = (AGENT_ID, "agent_2")
    kept = next(each for each in agents if each != gone_id)
    for agent_id in agents:
        install.agent(agent_id)
        await install.own(ana, agent_id)
    await install.sweep()
    [conn, *_] = await install.held()
    async with install.sessions.begin() as session:
        await store.add_share(
            session,
            tenant_id=install.tenant_id,
            connection_id=conn.id,
            audience="person",
            person_id=ben.account_id,
            requested_by=ben.account_id,
        )
    del install.state.agents[gone_id]

    [undone] = await move.undo(install.deps, install.tenant_id)
    assert undone.back == ("docs",) and len(install.servers(kept)) == 1

    async with install.sessions() as session:
        rows = await connection_moves.list_moves(session, tenant_id=install.tenant_id)
        holders = {
            each: await connector_tokens.list_holders(
                session, tenant_id=install.tenant_id, agent_id=install.ours(each), server_url=URL
            )
            for each in agents
        }
    assert all(r.undone_at is not None for r in rows), "nothing is left to put back"
    assert not holders[gone_id], "nobody's sign-in goes to an agent that is gone"
    assert holders[kept], "the agent that is there has the sign-in"
    assert await install.shared(conn) == {ben.account_id}, (
        "the move's shares end with the last agent; a person's share stays"
    )
    assert await move.undo(install.deps, install.tenant_id) == [], "nothing is left to undo"


async def test_own_sign_ins_move_beside_a_shared_key(install: Install, provider: str) -> None:
    ana, ben = install.people
    install.agent()
    await install.key("shared")
    await install.own(ana)
    await install.sweep()

    shared, own = await install.held()
    assert (shared.sign_in, own.sign_in) == ("key", "person")
    async with install.sessions() as session:
        rows = await connection_moves.list_moves(session, tenant_id=install.tenant_id)
        words = [
            moved.handles(
                rows,
                {shared.id: shared.key, own.id: own.key},
                await moved.signed_in(session, rows, person.account_id),
            )
            for person in (ana, ben)
        ]
    assert words == [
        {own.id: "docs", shared.id: "docs-2"},
        {shared.id: "docs"},
    ], "the agent's word is their own where they signed in, else the shared one"
    assert "Bearer 101 access" in install.asked_with, "their sign-in still works"
    assert shared.preapproved and own.preapproved, "it goes on with no question"

    await move.undo(install.deps, install.tenant_id)
    async with install.sessions() as session:
        [back] = await connector_tokens.list_holders(
            session, tenant_id=install.tenant_id, agent_id=install.ours(), server_url=URL
        )
    assert back.account_id == ana.account_id, "the agent has the sign-in back"


async def test_the_dry_run_says_who_signs_in_again_and_the_move_messages_nobody(
    install: Install,
) -> None:
    ana, ben = install.people
    install.agent()
    await install.signed_in(ana)
    await install.signed_in(ben)
    async with install.sessions.begin() as session:
        await make_routine(
            session, tenant=install.tenant, agent_id=AGENT_ID, created_by_user_id="101"
        )
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    assert "101" in planned.sign_in_again and planned.stops == ()
    await install.sweep()

    [conn] = await install.held()
    assert conn.sign_in == "person", "each person signs in themselves, as before"
    async with install.sessions() as session:
        assert await session.scalar(select(Routine.owner_notice)) is None


async def test_who_manages_it(install: Install) -> None:
    ana, ben = install.people
    for agent_id, person, key in (
        ("agent_1", ana, "same"),
        ("agent_2", ana, "same"),
        ("agent_3", ana, "other"),
        ("agent_4", ben, "same"),
    ):
        install.agent(agent_id)
        await install.owns(person, agent_id)
        await install.key(key, agent_id)
    await install.sweep()

    [one], [two], [three], [four] = [await install.held(f"agent_{n}") for n in range(1, 5)]
    assert one.id == two.id == four.id, "one server, one key, the same people: one connection"
    assert (one.key, one.added_by) == ("docs", None), "two managers leave it to the admins"
    assert one.name == "docs (agent_1)", "each is told by its agent once there are two"
    assert (three.key, three.name) == ("docs-agent-3", "docs (agent_3)"), "another key stays apart"
    assert three.added_by == ana.account_id


@pytest.mark.parametrize("order", [("agent_1", "agent_2"), ("agent_2", "agent_1")])
@pytest.mark.parametrize("renamed", [False, True])
async def test_two_servers_of_one_name_are_each_called_after_their_agent(
    install: Install, order: tuple[str, str], renamed: bool
) -> None:
    """Also when the second is found after the first moved; a name an admin gave stays."""
    first, second = order
    install.agent(first)
    await install.key(first, first)
    await install.start_move()
    await move.move_agent(install.deps, install.tenant_id, first)
    [one] = await install.held(first)
    assert (one.name, one.key) == ("docs", "docs"), "alone it has the server's own name"
    if renamed:
        async with install.sessions.begin() as session:
            await store.rename(
                session, tenant_id=install.tenant_id, connection_id=one.id, name="Handbook"
            )
    install.agent(second)
    await install.key(second, second)
    await move.move_agent(install.deps, install.tenant_id, second)

    [one], [two] = await install.held(first), await install.held(second)
    assert one.name == ("Handbook" if renamed else f"docs ({first})")
    assert (one.key, two.name) == ("docs", f"docs ({second})"), "a key never changes"
    async with install.sessions() as session:
        for agent_id, own, other in ((first, one, two), (second, two, one)):
            rows = await connection_moves.list_moves(
                session, tenant_id=install.tenant_id, agent_id=agent_id
            )
            found = moved.handles(rows, {own.id: own.key, other.id: other.key}, frozenset())
            assert found[own.id] == "docs", "its instructions still name its own server"


async def test_rules_and_names_go_on(install: Install) -> None:
    install.agent(url="http://docs.example.com:80/mcp")
    async with install.sessions.begin() as session:
        await agent_tool_rules.set_rule(
            session,
            tenant_id=install.tenant_id,
            agent_id=AGENT_ID,
            agent_name="Helper",
            tool_key="docs/delete",
            server_url="http://docs.example.com:80/mcp",
            rule="deny",
            set_by="101",
            actor=Subject(is_admin=True),
        )
    await install.sweep()

    [conn] = await install.held()
    assert conn.url == "https://docs.example.com/mcp"
    async with install.sessions() as session:
        [rule] = await agent_tool_rules.list_rules(
            session, tenant_id=install.tenant_id, agent_id=AGENT_ID
        )
    assert (rule.rule, rule.server_url) == ("deny", conn.url)


@pytest.mark.parametrize("trouble", ["down", "refuses"])
async def test_a_server_that_gives_no_tools(install: Install, trouble: str) -> None:
    install.agent(tools={"wipe": OFF})
    install.down, install.refuses = trouble == "down", 401 if trouble == "refuses" else None
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    assert not await install.sweep(), "it is asked again later"
    [conn] = await install.held()
    assert await install.levels(conn) == {}
    needs = ("none", None) if trouble == "down" else ("key", "key")
    assert (planned.sign_in, planned.needs) == (conn.sign_in, planned.needs) == needs

    if trouble == "down":
        install.down, install.now = False, NOW + timedelta(days=6)
        assert await install.sweep()
        assert (await install.levels(conn))["search"] == "full", "within the week"


async def test_after_a_week_the_tools_take_the_defaults(install: Install) -> None:
    install.agent(tools={"wipe": OFF})
    install.down = True
    await install.sweep()
    [conn] = await install.held()
    install.down, install.now = False, NOW + timedelta(days=8)
    async with install.sessions.begin() as session:
        listed = [{"name": tool} for tool in install.tools]
        await review.note_listing(session, conn, listed, now=install.now)
    assert await install.levels(conn) == {"search": None, "delete": "ask", "wipe": "none"}


async def test_a_server_found_later_takes_the_defaults(install: Install) -> None:
    await install.sweep()  # closes the workspace
    install.agent()
    agent = await install.turn()

    assert agent.mcp_servers == [] and install.servers() == []
    assert install.asked_with == [], "the turn does not wait for the server"
    [conn] = await install.held()
    async with install.sessions.begin() as session:
        await review.note_listing(session, conn, [{"name": "search"}], now=install.now)
    assert await install.levels(conn) == {"search": None}


async def test_a_move_stopped_halfway_is_finished(install: Install) -> None:
    install.agent()
    await install.key("k")
    install.on_update = lambda: httpx.Response(400, json={"error": {"type": "x", "message": "no"}})
    assert not await install.sweep()
    assert len(install.servers()) == 1, "the server is still there"
    halfway = await install.held()

    install.on_update = lambda: None
    assert await install.sweep()
    assert install.servers() == []
    assert await install.held() == halfway, "one connection"


async def test_without_a_public_address_the_agent_keeps_its_server(install: Install) -> None:
    """Nothing could reach a connection there, so the move leaves the agent and says why."""
    install.agent()
    there = install.deps
    nowhere = there.settings.model_copy(update={"mcp": McpSettings()})
    install.deps = dataclasses.replace(there, settings=nowhere)
    with capture_logs() as logs:
        assert await install.sweep() is False, "it is looked at again next hour"
    [skipped] = [each for each in logs if each["event"] == "connection.move_skipped"]
    assert skipped["reason"] == "DAIMON_MCP__PUBLIC_URL is not set"
    assert install.servers() and not await install.held()

    install.deps = there
    assert await install.sweep() and install.servers() == []


async def test_one_workspace_s_trouble_stops_no_other(install: Install) -> None:
    await _declare(install)
    install.agent("agent_1")  # `ledger` lists it, so its workspace has that one to keep too
    other = await Install(install.sessions).start()
    other.deps = install.deps
    other.state.agents = install.state.agents
    other.agent("agent_other")
    refused = f"tenant_id <> '{install.tenant_id}'"
    async with install.sessions.begin() as session:
        await session.execute(
            text(f"ALTER TABLE connection_moves ADD CONSTRAINT trouble CHECK ({refused})")
        )
    try:
        assert await install.sweep() is False
    finally:
        async with install.sessions.begin() as session:
            await session.execute(text("ALTER TABLE connection_moves DROP CONSTRAINT trouble"))
    assert install.servers("agent_1") and not other.servers("agent_other"), (
        "the other one has moved"
    )
    assert await install.sweep() and not install.servers("agent_1"), "and it is tried again"


async def test_an_isolated_agent_s_server_moves_too(install: Install) -> None:
    """It has the tools for connections, so nothing keeps a server on it."""
    install.agent()
    await install.key("k")
    install.state.agents[AGENT_ID]["metadata"][MA_METADATA_KEY_ISOLATED] = "true"  # type: ignore[index]
    assert await install.sweep()
    [conn] = await install.held()
    assert install.servers() == [] and conn.url == URL


async def test_a_turn_of_an_agent_not_moved_keeps_its_server_and_key(install: Install) -> None:
    install.agent()
    await install.key("k")
    install.on_update = lambda: httpx.Response(400, json={"error": {"type": "x", "message": "no"}})
    agent = await install.turn()
    keys = await resolve_agent_mcp_credentials(
        sessionmaker=install.sessions,
        fernet=FERNET,
        tenant_id=install.tenant_id,
        agent_id=install.ours(),
    )

    assert [server.url for server in agent.mcp_servers] == [URL]
    assert [key.token for key in keys] == ["k"], "the turn's vault is filled from these"


async def test_an_edit_at_that_moment_is_kept(install: Install) -> None:
    install.agent()

    def edited() -> None:
        install.on_update = lambda: None
        install.agent(tools={"search": OFF})
        install.state.agents[AGENT_ID]["version"] = 9

    install.on_update = edited
    await install.sweep()
    assert len(install.servers()) == 1, "what someone just changed is not thrown away"
    await install.sweep()
    [conn] = await install.held()
    assert install.servers() == [] and (await install.levels(conn))["search"] == "none"


async def test_an_agent_deleted_halfway_stops_nothing(install: Install) -> None:
    install.agent()

    def gone() -> httpx.Response | None:
        install.state.agents.clear()
        return None

    install.on_update = gone
    assert await install.sweep()


async def test_many_tools_and_a_plan_that_changes_nothing(install: Install) -> None:
    install.agent(tools={"tool_1": OFF})
    install.tools = [f"tool_{n}" for n in range(500)]
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    assert planned.tools is not None and len(planned.tools) == 500
    assert planned.people is None, "everyone here could ask the agent"
    assert planned.tools[1] == ("tool_1", "change", "none")
    assert await install.held() == [] and len(install.servers()) == 1, "a dry run changes nothing"

    await install.sweep()
    [conn] = await install.held()
    assert list((await install.levels(conn)).values()).count("ask") == 499


async def test_two_processes_move_an_agent_once(install: Install) -> None:
    install.agent()
    await asyncio.gather(
        *(move.move_agent(install.deps, install.tenant_id, AGENT_ID) for _ in range(2))
    )
    assert len(await install.held()) == 1


async def test_a_start_puts_no_moved_server_back(install: Install) -> None:
    install.agent()
    toolset = {"type": "mcp_toolset", "mcp_server_name": "docs"}
    spec = AgentSpec.model_validate(
        {
            "name": AGENT_ID,
            "model": "claude-sonnet-4-6",
            "mcp_servers": [{"type": "url", "name": "docs", "url": URL}],
            "tools": [{"type": "agent_toolset_20260401"}, toolset],
        }
    )
    start = partial(
        reconcile_agent,
        install.deps.changes.client,
        spec,
        tenant_id=install.tenant_id,
        dry_run=False,
        settings=None,
        sessions=install.sessions,
    )
    await start()
    assert len(install.servers()) == 1, "not moved yet"
    await install.sweep()

    await start()
    assert install.servers() == [], "it is a connection now"
    assert (await start()).action == Action.SKIPPED, "and the next start changes nothing"


@pytest.mark.parametrize("provider", ["selfhosted", "openai"])
async def test_an_agent_daimon_keeps_itself_moves_too(install: Install, provider: str) -> None:
    owner = str(install.people[0].account_id)
    scope = resource_scope(tenant_id=str(install.tenant_id), account_id=owner)
    records = SelfHostedAgents(install.sessions)
    harness = provider == "selfhosted"
    docs = MCPConnection(name="docs", url=URL, tool_policy={"wipe": "deny"} if harness else {})
    keyed = MCPConnection(
        name="keyed", url="https://keyed.example.com/mcp", credential_ref="HARNESS_MCP_CRED_KEYED"
    )
    spec = RecordSpec(
        name="helper",
        model=ModelRef(provider=provider, id="m"),
        mcp_servers=(docs, keyed),
        tools=None if harness else (ToolSpec(name="docs", kind="mcp_toolset", permission="ask"),),
    )
    agent_id = (await records.create(scope, spec, key="helper")).ref.id
    await install.sweep()

    [conn] = await install.held(agent_id)
    levels = await install.levels(conn)
    assert (levels["search"], levels["wipe"]) == (("full", "none") if harness else ("ask", "ask"))
    assert await install.opened(conn) == set(), "it never had it where people from outside read"
    after = (await records.resolve(scope, agent_id)).spec
    assert after.mcp_servers == (keyed,), "only the harness has the key of that one"

    await move.undo(install.deps, install.tenant_id)
    back = (await records.resolve(scope, agent_id)).spec
    assert (back.mcp_servers, back.tools) == ((keyed, docs), spec.tools)


@pytest.mark.parametrize("began", ["before", "after"])
async def test_a_relayed_turn_keeps_its_servers_until_it_ends(install: Install, began: str) -> None:
    ana, _ = install.people
    install.agent(tools={"wipe": OFF, "delete": ASK})
    await install.own(ana)
    await install.sweep()
    since = NOW + timedelta(minutes=-1 if began == "before" else 1)

    async with install.sessions() as session:
        served = await moved.still_served(
            session, {}, tenant_id=install.tenant_id, agent_id=AGENT_ID, since=since
        )
    if began == "after":
        assert served == {}, "a new turn has it as a connection"
        return
    [conn] = await install.held()
    assert (served["docs"].url, served["docs"].moved_to) == (URL, (conn.id,))
    said = [served["docs"].permission(tool) for tool in ("search", "delete", "wipe")]
    assert said == ["auto", "ask", "disabled"]


async def test_runs_keep_the_server_and_the_dry_run_says_which_do_not(install: Install) -> None:
    install.agent()
    async with install.sessions.begin() as session:
        await make_routine(
            session, tenant=install.tenant, agent_id=AGENT_ID, created_by_user_id="101"
        )
        await make_routine(session, tenant=install.tenant, agent_id=AGENT_ID)
        await make_routine(session, tenant=install.tenant, agent_id="agent_other")
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    assert planned.stops == ("Agent One",), "nobody is asked for it, so nobody could allow it"
    await install.sweep()

    [conn] = await install.held()
    assert conn.preapproved, "the other runs on with no press"


async def test_the_move_and_its_undo_message_nobody_then_or_later(install: Install) -> None:
    """Ana's routine runs on a server only Ben signed in to; both servers list tools after the
    days for it; and an admin is there to be told."""
    ana, ben = install.people
    sent: list[str] = []

    async def send(_: uuid.UUID, user: str, card: PostedCard) -> object:
        sent.append(f"{user}: {card.headline}")
        return card

    async def deliver() -> list[str]:
        await chat_cards.follow(
            install.deps.changes, install.deps.settings,
            platform="discord", send=send, now=install.now,
        )  # fmt: skip
        return sent

    async def run(person: Person, routine: uuid.UUID, conn: ConnectionRow) -> bool:
        place = CallPlace(
            install.tenant_id, "routine", "discord", "dm", person.account_id, None, None,
            routine_id=routine,
        )  # fmt: skip
        async with install.sessions() as session:
            caller = calls.ByAgent(await owner_turn(session, place, AGENT_ID), AsyncMock())

        async def work(reach: Reach) -> None:
            plan = await plan_upstream(install.deps.upstream, person, reach.connection)
            if isinstance(plan, NeedsSignIn | Refused):
                raise calls.unreached(plan)

        done = await calls.used(install.deps, caller, conn.key, "search", work)
        return not isinstance(done, Refused)

    install.agent()
    await install.own(ben)
    install.agent("agent_2", name="wiki", url="https://wiki.example.com/mcp")
    async with install.sessions.begin() as session:
        await set_role(session, ben.account_id, Role.ADMIN)
        await set_dm_enabled(session, tenant_id=install.tenant_id, enabled=True)
        theirs, bens = [
            await make_routine(
                session,
                tenant=install.tenant,
                agent_id=AGENT_ID,
                agent_name=f"of {person.platform_user_id}",
                created_by_user_id=person.platform_user_id,
            )
            for person in (ana, ben)
        ]
    planned = {
        each.server: each for each in await move_sweep.plan(install.deps, [install.tenant_id])
    }
    assert (planned["docs"].stops, planned["wiki"].stops) == (("of 101",), ())

    install.down = True
    await install.sweep()
    install.now = NOW + timedelta(days=8)
    [docs], [wiki] = await install.held(), await install.held("agent_2")
    async with install.sessions.begin() as session:
        for conn in (docs, wiki):
            await review.note_listing(session, conn, [{"name": "search"}], now=install.now)
    assert [await run(ana, theirs.id, docs), await run(ben, bens.id, docs)] == [False, True]
    assert await deliver() == []
    await move.undo(install.deps, install.tenant_id)
    assert not await run(ben, bens.id, docs), "his agent has the server itself again"
    await run(ana, theirs.id, docs)
    install.now += timedelta(days=1)
    assert await deliver() == []


async def _declare(
    install: Install,
    *others: Install,
    agent: str = "agent_1",
    changes: Sequence[str] = ("book",),
) -> None:
    """The operator's servers: two packs and a data server, which list agents as they did, and a
    data server for each other workspace."""

    def signed(name: str, agent: str, **fields: JsonValue) -> dict[str, JsonValue]:
        at = {"name": name, "url": f"https://{name}.example.com/mcp", "issuer": "daimon"}
        here = {"audience": name, "workspaces": [f"discord:{install.tenant.external_id}"]}
        return {**at, **here, "agents": [agent], **fields}

    tools: list[JsonValue] = [["summary", "read"], *([name, "write"] for name in changes)]
    servers = [
        signed("pack", agent, connection=True),
        signed("labs", "agent_9", connection=True),
        signed("ledger", "agent_1", door={"tools": tools}),
    ]
    for each in others:
        there = [f"discord:{each.tenant.external_id}"]
        door = {"tools": [["summary", "read"]]}
        servers.append(signed("ledger-2", "agent_1", workspaces=there, door=door))
    identity = McpIdentitySettings.model_validate({"servers": servers})
    settings = install.deps.settings.model_copy(update={"mcp_identity": identity})
    install.deps = dataclasses.replace(install.deps, settings=settings)
    await declared.refresh(install.sessions, identity)


@pytest.mark.parametrize("by_id", [False, True])
async def test_an_operator_s_servers_go_to_who_could_ask_their_agents(
    install: Install, by_id: bool
) -> None:
    """Claim 12: a declaration's `agents` list alone gives nobody anything. It may hold names or
    ids."""
    ours = derive_agent_uuid(tenant_id=install.tenant_id, ma_agent_id="agent_1")
    await _declare(install, agent=str(ours) if by_id else "agent_1")
    for agent_id in ("agent_1", "agent_2"):
        url = relay_url("https://daimon.example.com/mcp", "pack")
        install.agent(agent_id, name="pack", url=url, tools={"wipe": OFF})
    async with install.sessions.begin() as session:
        await make_routine(
            session, tenant=install.tenant, agent_id="agent_1", created_by_user_id="101"
        )
    await install.sweep()

    assert install.servers("agent_1") == []
    assert len(install.servers("agent_2")) == 1, "it was not listed, so it had nothing from it"
    ledger, pack = await install.held("agent_1")
    assert (pack.signed_server, ledger.signed_server) == ("pack", "ledger")
    assert await install.shared(pack) == {None}
    assert await install.shared(ledger) == set(), "its Spaces say who reaches it"
    assert install.asked_with == [], "the sweep has no key to ask them with"
    async with install.sessions.begin() as session:
        shares = await store.list_shares(session, tenant_id=install.tenant_id)
        listed = [{"name": name} for name in ("summary", "book", "wipe")]
        for conn in (pack, ledger):
            await review.note_listing(session, conn, listed, now=install.now)
    assert {share.connection_id for share in shares} == {pack.id}, "nobody gains the other pack"
    assert pack.preapproved and ledger.preapproved, "nobody is asked, nor a routine's owner"
    assert await install.levels(pack) == {"summary": "ask", "book": "ask", "wipe": "none"}
    assert (await install.levels(ledger))["summary"] == "full", "a read of the declaration"


async def test_company_data_works_before_the_first_sweep(install: Install) -> None:
    """A release replaces the MCP service first, and people go on asking meanwhile."""
    async with install.sessions.begin() as session:
        await connection_moves.hold(session, tenant_id=install.tenant_id)
    await _declare(install)
    install.agent("agent_1", name="docs", url=URL)
    before = install.servers("agent_1")

    await move_sweep.open_data_servers(install.deps)

    async with install.sessions.begin() as session:
        rows = await store.list_connections(session, tenant_id=install.tenant_id)
        [ledger] = [conn for conn in rows if conn.signed_server == "ledger"]
        assert await connection_moves.unopened(session) == [], "a later start asks no provider"
        listed = [{"name": name} for name in ("summary", "book")]
        await review.note_listing(session, ledger, listed, now=install.now)
        assert await connection_moves.unopened(session) == [], "nor once an app listed them"
    assert await install.levels(ledger) == {"summary": "full", "book": "ask"}
    assert install.servers("agent_1") == before, "nothing moved"


@pytest.mark.parametrize("safety", [True, False])
async def test_a_declared_change_asks_first_whatever_tool_safety_says(
    install: Install, safety: bool
) -> None:
    """Neither a name that reads like a read nor tool safety off lets a change run alone."""
    async with install.sessions.begin() as session:
        await connection_moves.hold(session, tenant_id=install.tenant_id)
    await _declare(install, changes=("book", "get_booked", "wipe"))
    settings = install.deps.settings
    tool_safety = settings.tool_safety.model_copy(update={"enabled": safety})
    settings = settings.model_copy(update={"tool_safety": tool_safety})
    install.deps = dataclasses.replace(install.deps, settings=settings)
    install.agent("agent_1", name="docs", url=URL)
    async with install.sessions.begin() as session:
        await agent_tool_rules.set_rule(
            session,
            tenant_id=install.tenant_id,
            agent_id="agent_1",
            agent_name="docs",
            tool_key="ledger/wipe",
            server_url="https://ledger.example.com/mcp",
            rule="deny",
            set_by="101",
            actor=Subject(is_admin=True),
        )

    await move_sweep.open_data_servers(install.deps)

    async with install.sessions.begin() as session:
        rows = await store.list_connections(session, tenant_id=install.tenant_id)
        [ledger] = [conn for conn in rows if conn.signed_server == "ledger"]
        listed = [{"name": name} for name in ("summary", "book", "get_booked", "wipe")]
        await review.note_listing(session, ledger, listed, now=install.now)
    changes = {"book": "ask", "get_booked": "ask", "wipe": "none"}
    assert await install.levels(ledger) == {"summary": "full", **changes}


@pytest.mark.parametrize("troubled", [0, 1])
async def test_trouble_in_one_workspace_leaves_the_others_their_company_data(
    install: Install, troubled: int
) -> None:
    other = await Install(install.sessions).start()
    both = (install, other)
    async with install.sessions.begin() as session:
        for each in both:
            await connection_moves.hold(session, tenant_id=each.tenant_id)
    await _declare(install, other)
    other.state.agents = install.state.agents
    for each, agent_id in zip(both, ("agent_a", "agent_b"), strict=True):
        each.agent(agent_id)
        each.state.agents[agent_id]["name"] = "agent_1"  # as the declaration lists it
    refused = f"tenant_id <> '{both[troubled].tenant_id}'"
    async with install.sessions.begin() as session:
        await session.execute(
            text(f"ALTER TABLE connection_moves ADD CONSTRAINT trouble CHECK ({refused})")
        )
    try:
        await move_sweep.open_data_servers(install.deps)
    finally:
        async with install.sessions.begin() as session:
            await session.execute(text("ALTER TABLE connection_moves DROP CONSTRAINT trouble"))
    async with install.sessions() as session:
        assert await connection_moves.unopened(session) == [both[troubled].tenant_id]


async def test_an_address_of_daimon_s_own_is_no_connection(install: Install) -> None:
    """The operator took the server away, and the agent still holds its relay address."""
    url = relay_url("https://daimon.example.com/mcp", "gone")
    install.agent(name="gone", url=url)
    await install.sweep()
    assert [server["url"] for server in install.servers()] == [url]
    assert await install.held() == []
