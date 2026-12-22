"""A fresh Discord session reaches its declared receiver through the mounted app."""

from __future__ import annotations

import asyncio
import json
from contextvars import Context
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from aiohttp import web
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.authz import AgentRef, Place, Subject, Surface
from daimon.core.config import McpIdentitySettings
from daimon.core.mcp_identity import encode_seed, generate_signing_key
from daimon.core.scope import ResolvedConfig
from daimon.core.session_snapshot import hash_mcp_servers, hash_tools
from daimon.core.stores import audience_facts, discord_raw_facts, mux_state, turn_origins
from daimon.core.stores.accounts import get_account
from daimon.core.stores.domain import Role
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_sessions import get_thread_session_by_id
from daimon.core.turn.admission import AdmissionGrant
from daimon.core.turn.binding import prepared_persistence
from daimon.core.turn.prepare import bind_session
from daimon.core.workspace_transfer import PreparedReplacement
from daimon.testing.db import db_committing_engine as db_committing_engine
from daimon.testing.db import db_committing_pool as db_committing_pool
from daimon.testing.db import statements
from daimon.testing.factories import make_platform_principal
from daimon.testing.ma_models import ma_agent
from daimon.testing.membership import FixtureMembershipResolver
from daimon_door import Door, MemorySpentIds
from mux.testing.drivers.anthropic.ma import NotHandled
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import async_sessionmaker
from structlog.testing import capture_logs

from packages.adapters.mcp.tests import test_door_relay as relay
from packages.adapters.mcp.tests.test_door_relay import wire as wire
from packages.core.tests.discord_admission import DiscordAPI
from packages.core.tests.test_door_decision import MESSAGE
from packages.core.tests.test_session_preparation import (
    _admission,
    _deps,
    _ReceiverVaults,
    _register,
    _Transport,
)
from packages.core.tests.test_signed_evidence import (
    AGENT,
    ASKER,
    GENERAL,
    GUILD,
    THREAD,
    _install,
    _publication,
)


async def _admitted_room(sessions, transport, *, attended):
    raw = _publication()
    room = await _install(sessions, 1, raw)
    now = datetime.now(UTC)
    async with sessions.begin() as db:
        tenant = await get_tenant(db, room.tenant_id)
        account = await get_account(db, room.caller.person)
        assert tenant is not None and account is not None
        await make_platform_principal(
            db, tenant=tenant, account=account, platform="discord", external_id=ASKER
        )
        generation = await audience_facts.publish_facts(
            db,
            tenant_id=tenant.id,
            rooms=room.rows,
            now=now,
            fresh_until=now + timedelta(minutes=3),
        )
        await discord_raw_facts.replace_raw_facts(
            db, tenant_id=tenant.id, facts=raw, generation=generation, now=now
        )

    agent = ma_agent(
        id=AGENT,
        name="reader",
        tenant_id=tenant.id,
        mcp_servers=[],
        tools=[
            {
                "type": "custom",
                "name": "ordinary",
                "description": "Read an item",
                "input_schema": {"type": "object"},
            }
        ],
    )
    _register(transport.state, agent)
    place = Place(channel_id=THREAD, parent_channel_id=GENERAL, public_thread=True)
    admission = replace(
        _admission(account=account, agent=agent),
        config=ResolvedConfig(
            agent_name=agent.name, environment_name="default", responder_ma_agent_id=agent.id
        ),
        origin_channel_id=GENERAL,
        origin_thread_id=THREAD,
        budget_channel_id=GENERAL,
        memory_read_only=True,
        grant=AdmissionGrant(
            tenant_id=tenant.id,
            subject=Subject(platform_user_id=ASKER),
            surface=Surface.CHANNEL,
            turn_place=place,
            agent=AgentRef.of(agent.name),
            run_place=place,
            channel_id=GENERAL,
            thread_id=THREAD,
            is_dm=False,
            public_thread=True,
            human_invocation=attended,
            platform="discord",
        ),
    )
    return room, admission


async def _bind_mention(deps, prepared, tenant_id):
    admission = prepared.admission
    persistence = await prepared_persistence(
        deps,
        admission,
        tenant_id=tenant_id,
        platform="discord",
        thread_id=THREAD,
        session_id=prepared.ma_session_id,
        mapping_id=prepared.mapping_id,
    )
    async with deps.sessionmaker.begin() as db:
        now = await mux_state.database_clock(db)
        origin = await turn_origins.create_origin(
            db,
            tenant_id=tenant_id,
            account_id=admission.account_id,
            platform="discord",
            parent_channel_id=GENERAL,
            thread_id=THREAD,
            responder_ma_agent_id=admission.agent.id,
            responder_name=admission.agent.name,
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            now=now,
            expires_at=now + timedelta(minutes=2),
            sender_foreign=False,
            shared_channel=False,
            public_thread=True,
            platform_message_id=MESSAGE,
            direct_mention_message_id=MESSAGE,
            direct_mention_user_id=ASKER,
            mention_check=lambda: True,
        )
        lease = await mux_state.acquire_lease(
            db,
            persistence.slot,
            holder="reader-worker",
            turn_id="reader-turn",
            clock=mux_state.database_clock,
            ttl=timedelta(seconds=150),
        )
        grant = prepared.snapshot.chat_session_id
        assert grant is not None
        bound = await turn_origins.bind_origin_session(
            db,
            origin_id=origin.id,
            chat_session_id=grant,
            human_invocation=True,
            memory_read_only=admission.memory_read_only,
            attended=True,
            lease=lease,
            direct_mention_message_id=MESSAGE,
            direct_mention_user_id=ASKER,
            mention_check=lambda: True,
        )
        assert bound == (grant, lease.holder, lease.fence)
    return lease


class World:
    """One Discord room, the simulated provider and Discord, and what the provider was sent."""

    def __init__(self, sessions, monkeypatch, wire):
        self.sessions = sessions
        self.transport = _Transport()
        self.vaults = _ReceiverVaults()
        self.creates = []
        self.credentials = []
        self.refuse_receivers = False
        self.discovered = []
        self.key = generate_signing_key()
        self.monkeypatch = monkeypatch
        self.wire = wire
        self.app = None

    async def start(self, *, attended=True, declared=True, agents=("reader",)):
        self.settings = relay._settings(
            self.wire.url,
            ca=self.wire.ca,
            workspaces=[f"discord:{GUILD}"],
            agents=list(agents),
            door={"tools": [["read", "read"]]},
        )
        self.settings.mcp_identity.signing_key = SecretStr(encode_seed(self.key))
        self.undeclared = self.settings.model_copy(
            update={"mcp_identity": McpIdentitySettings(signing_key=encode_seed(self.key))}
        )
        settings = self.settings if declared else self.undeclared
        self.transport.extra_handlers.extend((self._observe, self.vaults.handler))
        self.transport.before_request = self._provider_connects
        self.room, self.admission = await _admitted_room(
            self.sessions, self.transport, attended=attended
        )
        self.discord = DiscordAPI(self.monkeypatch, settings, self.room.raw)
        self.deps = replace(
            _deps(self.sessions, self.transport),
            settings=settings,
            mcp=settings.mcp,
            public_url=str(settings.mcp.public_url),
            membership_resolver=FixtureMembershipResolver(ASKER),
        )
        self.app = create_mcp_app(
            settings=settings, sessionmaker=self.sessions, anthropic=self.deps.anthropic
        )
        self.wire.receiver = Door(
            "tools",
            [self.key.public_key()],
            workspace=f"discord:{GUILD}",
            issuer="example",
            spent=MemorySpentIds(),
            tools=(("read", "read"),),
        )

    def http(self):
        return httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.app), base_url="https://app.example"
        )

    def _observe(self, request):
        if request.method == "POST":
            if request.url.path == "/v1/sessions":
                body = json.loads(request.content)
                self.creates.append(body)
                if self.refuse_receivers and isinstance(body["agent"], dict):
                    return httpx.Response(
                        400,
                        json={"error": {"type": "invalid_request_error", "message": "refused"}},
                    )
            elif request.url.path.endswith("/credentials"):
                auth = json.loads(request.content)["auth"]
                if "/mcp-identity/" in auth["mcp_server_url"]:
                    self.credentials.append(auth)
        raise NotHandled

    async def _provider_connects(self, request):
        """Managed Agents lists a new session's tools before Daimon has stored the session."""
        if (request.method, request.url.path) != ("POST", "/v1/sessions"):
            return
        if not isinstance(json.loads(request.content)["agent"], dict) or self.refuse_receivers:
            return
        await asyncio.create_task(self._discover(), context=Context())

    async def _discover(self):
        (credential,) = self.credentials
        self.wire.replies.extend(
            (
                relay._json_reply(
                    b'{"jsonrpc":"2.0","id":0,"result":{"protocolVersion":"2025-06-18",'
                    b'"capabilities":{"tools":{}},"serverInfo":{"name":"tools","version":"1"}}}'
                ),
                web.Response(status=202),
                relay._json_reply(
                    b'{"jsonrpc":"2.0","id":9,"result":{"tools":['
                    b'{"name":"unlisted","inputSchema":{"type":"object"}},'
                    b'{"name":"read","inputSchema":{"type":"object"}}]}}'
                ),
            )
        )
        initialize = {
            "jsonrpc": "2.0",
            "id": 0,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "provider", "version": "1"},
            },
        }
        async with self.http() as http:
            for method, body in (
                ("POST", initialize),
                ("POST", relay.NOTIFICATION),
                ("GET", None),
                ("POST", relay.LIST | {"params": {"_meta": {"progressToken": 1}}}),
                ("DELETE", None),
            ):
                response = await http.request(
                    method,
                    credential["mcp_server_url"],
                    headers={"authorization": f"Bearer {credential['token']}"},
                    json=body,
                )
                self.discovered.append((method, response.status_code, response.content))

    async def bind(self, admission=None, *, deps=None, **options):
        admission = admission or self.admission
        return await bind_session(
            deps or self.deps,
            admission,
            tenant_id=self.room.tenant_id,
            platform="discord",
            external_user_id=ASKER,
            thread_id=THREAD,
            session_account_id=admission.account_id,
            **({"reuse_existing": True} | options),
        )

    async def stored(self, prepared):
        async with self.sessions() as db:
            row = await get_thread_session_by_id(db, id=prepared.mapping_id)
        assert row is not None and row.effective_config == prepared.snapshot
        assert row.ma_session_id == prepared.ma_session_id
        return row


@pytest.fixture
async def world(db_clean, db_committing_engine, monkeypatch, wire):
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    built = World(sessions, monkeypatch, wire)
    try:
        yield built
    finally:
        if built.app is not None:
            await built.deps.anthropic.close()


def _is_ordinary(world, prepared, body):
    snapshot = prepared.snapshot
    assert snapshot.door_mount is None
    assert "door_mount" not in snapshot.model_dump(mode="json")
    assert snapshot.tools_sha256 == hash_tools(world.admission.agent.tools)
    assert snapshot.mcp_servers_sha256 == hash_mcp_servers(())
    assert body["agent"] == AGENT and body["vault_ids"] == [snapshot.vault_id]
    assert "daimon_chat_session_id" not in body["metadata"]


async def test_nothing_changes_without_a_declared_receiver(world):
    """Everything but the declaration is ready: signer, Discord, room, person and mention."""
    await world.start(declared=False)
    engine = world.sessions.kw["bind"]
    # Without settings there is no registry to read, so this is the ordinary creation path.
    unaware = replace(world.deps, settings=None)
    await world.bind(deps=unaware, reuse_existing=False)
    seen = []
    for deps in (unaware, world.deps):
        world.transport.calls.clear()
        with statements(engine) as sql:
            prepared = await world.bind(deps=deps, reuse_existing=False)
        await world.stored(prepared)
        body = world.creates[-1]
        _is_ordinary(world, prepared, body)
        vault = prepared.snapshot.vault_id
        seen.append(
            (
                sql,
                [(verb, path.replace(vault, "vault")) for verb, path in world.transport.calls],
                {**body, "vault_ids": len(body["vault_ids"])},
                prepared.snapshot.model_copy(update={"vault_id": "vault"}),
            )
        )
    before, after = seen
    assert after == before
    assert not world.credentials and not world.vaults.archived

    assert not hasattr(world.app.state, "signed_room")
    assert not hasattr(world.app.state, "decide_personal")
    async with world.http() as http:
        for method in ("GET", "POST", "DELETE"):
            response = await http.request(method, relay.PATH)
            assert response.status_code == 404
    assert not world.wire.posts and world.discord.bot_reads == 0


@pytest.mark.parametrize("case", ["unattended", "ineligible", "rejected"])
async def test_a_session_without_the_receiver_is_created_as_before(world, case):
    world.refuse_receivers = case == "rejected"
    await world.start(
        attended=case != "unattended", agents=() if case == "ineligible" else ("reader",)
    )
    with capture_logs() as logs:
        prepared = await world.bind()
    await world.stored(prepared)
    _is_ordinary(world, prepared, world.creates[-1])
    fallback = relay._events(logs, "session.door_fallback")
    if case == "rejected":
        refused, _ = world.creates
        assert refused["vault_ids"] == ["vlt_1", "vlt_0"]
        assert [event["stage"] for event in fallback] == ["create"]
        assert world.vaults.archived == ["vlt_1"] and len(world.credentials) == 1
    else:
        assert len(world.creates) == 1 and not fallback
        assert not world.credentials and list(world.vaults.names) == ["vlt_0"]
    assert not world.discovered and not world.wire.posts


@pytest.mark.parametrize("replaces", [False, True], ids=["first", "replacement"])
async def test_a_mention_opens_a_session_that_can_read(world, replaces):
    await world.start()
    admission, previous = world.admission, None
    if replaces:
        # Created before the receiver was declared, then replaced on a direct mention.
        previous = await world.bind(deps=replace(world.deps, settings=world.undeclared))
        assert previous.snapshot.door_mount is None
        world.creates.clear()
        agent = ma_agent(
            id=AGENT,
            name=admission.agent.name,
            tenant_id=world.room.tenant_id,
            model="claude-opus-5",
            tools=admission.agent.tools,
        )
        _register(world.transport.state, agent)
        admission = replace(admission, agent=agent)

    async def transfer(**_):
        return PreparedReplacement(
            extra_resources=(),
            transfer_file_id=None,
            transfer_kind="transcript",
            user_prefix="Earlier work.",
        )

    prepared = await world.bind(admission, transfer=transfer)
    row = await world.stored(prepared)
    assert not prepared.reused
    assert row.predecessor_id == (previous.mapping_id if previous else None)
    snapshot = prepared.snapshot
    mount = snapshot.door_mount
    assert mount is not None, "the fresh session did not install the receiver"
    (slot,), (credential,), (created,) = mount.slots, world.credentials, world.creates
    assert slot.name == "tools"
    assert credential["mcp_server_url"] == slot.local_url == f"https://app.example{relay.PATH}"
    assert created["vault_ids"] == [mount.relay_vault_id, snapshot.vault_id]
    # The hashes cover the ordinary tools only, so the next mention finds no difference.
    assert snapshot.tools_sha256 == hash_tools(admission.agent.tools)
    assert snapshot.mcp_servers_sha256 == hash_mcp_servers(())
    assert [tool.get("name") for tool in created["agent"]["tools"][:-1]] == ["ordinary"]
    assert created["agent"]["tools"][-1] == {
        "type": "mcp_toolset",
        "mcp_server_name": "tools",
        "default_config": {"enabled": False, "permission_policy": {"type": "always_ask"}},
        "configs": [{"name": "read", "enabled": True, "permission_policy": {"type": "always_ask"}}],
    }
    assert world.transport.state.ma.agents[AGENT]["mcp_servers"] == []

    # What the provider heard while the session was still being created.
    assert [(method, status) for method, status, _ in world.discovered] == [
        ("POST", 200),
        ("POST", 202),
        ("GET", 405),
        ("POST", 200),
        ("DELETE", 405),
    ]
    assert world.discovered[3][2] == (
        b'{"jsonrpc":"2.0","id":9,"result":{"tools":[{"name":"read",'
        b'"inputSchema":{"type":"object"}}]}}'
    )
    assert world.discord.bot_reads == 0

    lease = await _bind_mention(world.deps, prepared, world.room.tenant_id)
    try:
        world.wire.replies.append(relay._json_reply(relay.PRIVATE_RESULT))
        with capture_logs() as logs:
            async with world.http() as http:
                response = await http.post(
                    credential["mcp_server_url"],
                    headers={"authorization": f"Bearer {credential['token']}"},
                    json=relay.CALL
                    | {"params": relay.CALL["params"] | {"_meta": {"progressToken": 2}}},
                )
        assert (response.status_code, response.content) == (200, relay.PROJECTED)
        assert world.wire.posts == ["/mcp"] * 4
        envelope, identity, call = world.wire.calls[-1]
        assert call is not None
        assert envelope["params"]["arguments"] == relay.CALL["params"]["arguments"]
        assert list(envelope["params"]["_meta"]) == ["daimon/audience"]
        expected = [("tools", relay._digest(identity.token_id))]
        assert relay._read_events(logs, "door.read_signed") == expected
        assert relay._read_events(logs, "door.read_released") == expected
        assert world.discord.bot_reads == 1
        assert not relay._events(logs, "mcp_identity.relay_refused")
        assert credential["token"] not in repr(logs)
    finally:
        async with world.sessions.begin() as db:
            await mux_state.release_lease(db, lease)

    again = await world.bind(admission)
    assert again.reused and again.mapping_id == prepared.mapping_id
    assert len(world.creates) == 1 and len(world.credentials) == 1
