"""The caller's own data tools: only a person, only their own, counts as data."""

import dataclasses
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import cast

import pytest
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.middleware.host_call_gate import HostCallGate
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import my_data as tool
from daimon.core import host_calls
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.stores import connections, connector_tokens
from daimon.core.stores.domain import Role
from daimon.core.stores.host_call_cards import create_card, get_card, mark_posted
from daimon.core.stores.turn_origins import create_origin
from daimon.core.turn_origin import current_execution_origin_id
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.shared_helpers import settings as make_settings
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import production_identity_middleware
from .parity_fakes import fake_runtime, make_auth

SECRET = b"personal-data-tool-test-secret-32bytes"
URL = "https://mcp.example.com/mcp"


@pytest.fixture
def card_confirmed(monkeypatch):
    """These tests cover the data calls; `test_card_gate` covers the person's card."""

    async def confirmed(*_a, **_k):
        return None

    monkeypatch.setattr(tool, "require_card", confirmed)


@pytest.mark.parametrize("extra", [{"foreign_home_id": "other-org"}, {"agent_id": uuid.uuid4()}])
async def test_forget_when_not_a_person_then_refused(extra):
    with pytest.raises(ToolError):
        await tool._forget_impl(fake_runtime(), make_auth(**extra), str(uuid.uuid4()))


@pytest.mark.parametrize(
    ("catalog", "id_kind"), [("present", "listed"), ("present", "raw"), ("removed", "listed")]
)
async def test_forget_uses_an_obtainable_agent_id_and_clears_only_the_callers_store(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    id_kind: str,
    catalog: str,
):
    from daimon.core.stores.agent_memory_stores import (
        get_personal_memory_store_id,
        insert_personal_memory_store,
    )
    from mux.testing.drivers.anthropic.ma import (
        FakeMemoryStoreState,
        build_fake_anthropic,
        combine_handlers,
        make_fake_ma_handler,
        make_fake_memory_store_handler,
    )

    tenant = await make_tenant(db_session, platform="discord")
    me, other = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    await make_platform_principal(
        db_session, tenant=tenant, account=me, platform="discord", external_id="u-me"
    )
    memory_state = FakeMemoryStoreState()
    handler = combine_handlers(make_fake_memory_store_handler(memory_state), make_fake_ma_handler())
    opened: list[str] = []

    def track(request):
        if request.method == "GET" and request.url.path.startswith("/v1/memory_stores/"):
            opened.append(str(request.url))
        return handler(request)

    client = build_fake_anthropic(track)
    caller_agent = await client.beta.agents.create(
        name="caller",
        model="claude-sonnet-4-6",
        metadata={"daimon_tenant": str(tenant.id), "daimon_name": "caller"},
    )
    agent = (
        await client.beta.agents.create(
            name="helper",
            model="claude-sonnet-4-6",
            metadata={"daimon_tenant": str(tenant.id), "daimon_name": "helper"},
        )
        if catalog == "present"
        else None
    )
    agent_uuid = (
        derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
        if agent is not None
        else uuid.uuid4()
    )
    stores = []
    for account, agent_id, path in (
        (me, agent_uuid, "/mine.md"),
        (other, uuid.uuid4(), "/theirs.md"),
    ):
        store = await client.beta.memory_stores.create(name="personal")
        await client.beta.memory_stores.memories.create(store.id, path=path, content="private")
        await insert_personal_memory_store(
            db_session,
            tenant_id=tenant.id,
            agent_id=agent_id,
            account_id=account.id,
            memory_store_id=store.id,
        )
        stores.append(store)
    now = datetime.now(UTC)
    turn_agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=caller_agent.id)
    origin = await create_origin(
        db_session,
        tenant_id=tenant.id,
        account_id=me.id,
        platform="discord",
        parent_channel_id="D1",
        thread_id="T1",
        responder_ma_agent_id=caller_agent.id,
        responder_name="caller",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        expires_at=now + timedelta(hours=1),
        now=now,
        sender_foreign=False,
        shared_channel=False,
        chat_session_id="session-1",
    )
    token, _, _ = await mint_chat_mcp_token(
        db_session,
        account_id=me.id,
        agent_id=turn_agent_id,
        secret=SECRET,
        now=now,
        chat_session_id="session-1",
    )
    await db_session.commit()
    settings = make_settings()
    runtime = cast(
        McpRuntime,
        SimpleNamespace(session_factory=db_session_factory, client=client, settings=settings),
    )
    mcp = FastMCP(
        "personal data", auth=DaimonJWTVerifier(secret=SECRET, sessionmaker=db_session_factory)
    )
    edge = production_identity_middleware(db_session_factory, settings=settings)
    edge.attach_host_call_gate(HostCallGate(runtime, public_url=URL))
    mcp.add_middleware(edge)
    tool.register_my_data_tools(mcp, runtime)
    app = mcp.http_app(path="/mcp", stateless_http=True)
    listed_call = await call_mcp_tool(app, token=token, name="list_my_data")
    listed_result = listed_call["result"]
    assert isinstance(listed_result, dict) and not listed_result.get("isError"), listed_call
    listed = listed_result["structuredContent"]
    assert isinstance(listed, dict)
    assert listed["memory_agents"] == [
        {"id": str(agent_uuid), "name": "helper" if agent else "Removed agent"}
    ]
    assert "memory" not in listed and opened == [], "listing opens no store or path"
    chosen = listed["memory_agents"][0]["id"] if id_kind == "listed" else agent.id
    args = {"kind": "memory", "origin_context_id": str(origin.id), "agent_id": chosen}
    # The ordinary credential has no approval; the store must stay intact.
    unconfirmed = await call_mcp_tool(app, token=token, name="remove_my_data", arguments=args)
    assert unconfirmed["result"].get("isError"), unconfirmed
    assert [row["path"] for row in memory_state.memories[stores[0].id]] == ["/mine.md"]
    async with db_session_factory.begin() as session:
        made = await create_card(
            session,
            tenant_id=tenant.id,
            origin_id=origin.id,
            requester_account_id=me.id,
            requester_platform_user_id="u-me",
            platform="discord",
            channel_id="D1",
            thread_id="T1",
            executing_agent_id=turn_agent_id,
            executing_ma_agent_id=caller_agent.id,
            agent_name="caller",
            tool_name="remove_my_data",
            args_digest=host_calls.canonical_call_digest(
                route=host_calls.ROUTE_DAIMON,
                server=URL,
                tool="remove_my_data",
                args=args,
                executing_agent_id=turn_agent_id,
            ),
            reference={
                "route": host_calls.ROUTE_DAIMON,
                "server": URL,
                "args": args,
                host_calls.ASKED_AT: now.isoformat(),
            },
            expires_at=now + timedelta(hours=1),
        )
        assert made is not None
        await mark_posted(session, card_id=made.row.id, message_id="card-1")

    async def not_admin(_user: str) -> bool:
        return False

    pressed = await host_calls.press_host_call(
        sessionmaker=db_session_factory,
        enabled=True,
        tenant_id=tenant.id,
        card_id=made.row.id,
        action="approve",
        clicker="u-me",
        message_id="card-1",
        current_admin=not_admin,
        now=datetime.now(UTC),
        queue_wake=False,
    )
    assert pressed is not None and pressed.approved

    async def confirmed_call(confirmed_token, name, arguments):
        answer = await call_mcp_tool(
            app, token=confirmed_token, name=name, arguments=dict(arguments)
        )
        result = answer["result"]
        assert isinstance(result, dict) and not result.get("isError"), answer
        return result

    runner = host_calls.ConfirmedCallRunner(
        sessionmaker=db_session_factory,
        secret=SECRET,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="T1",
        executing_agent_id=turn_agent_id,
        call_tool=confirmed_call,
        clock=lambda: datetime.now(UTC),
    )
    context = current_execution_origin_id.set(origin.id)
    try:
        await host_calls.run_confirmed_calls(runner)
    finally:
        current_execution_origin_id.reset(context)
    async with db_session_factory() as session:
        card = await get_card(session, tenant_id=tenant.id, card_id=made.row.id)
    assert card is not None and card.status == "applied", card
    for store, expected in zip(stores, ([], ["/theirs.md"]), strict=True):
        records = await client.beta.memory_stores.memories.list(store.id, path_prefix="/")
        assert [item.path async for item in records] == expected
    async with db_session_factory() as session:
        assert (
            await get_personal_memory_store_id(
                session, tenant_id=tenant.id, agent_id=agent_uuid, account_id=me.id
            )
            == stores[0].id
        )


async def test_disconnect_when_nothing_connected_then_tool_error(monkeypatch, card_confirmed):
    async def none(*_a, **_k):
        return 0

    monkeypatch.setattr(tool.profile, "disconnect_token", none)
    with pytest.raises(ToolError):
        await tool._disconnect_impl(fake_runtime(), make_auth(), kind="slack")


async def test_a_person_ends_their_own_sign_in_to_a_connection(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], card_confirmed
):
    from daimon.core.stores.agent_memory_stores import insert_personal_memory_store
    from mux.testing.drivers.anthropic.ma import (
        FakeMemoryStoreState,
        build_fake_anthropic,
        combine_handlers,
        make_fake_ma_handler,
        make_fake_memory_store_handler,
    )

    tenant = await make_tenant(db_session, platform="discord")
    me, other = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    memory_state = FakeMemoryStoreState()
    memory_handler = make_fake_memory_store_handler(memory_state)
    opened: list[str] = []

    def handler(request):
        if request.method == "GET" and request.url.path.startswith("/v1/memory_stores/"):
            opened.append(str(request.url))
        return memory_handler(request)

    memory_client = build_fake_anthropic(combine_handlers(handler, make_fake_ma_handler()))
    personal = await memory_client.beta.memory_stores.create(name="personal")
    await memory_client.beta.memory_stores.memories.create(
        personal.id, path="/private.md", content="never show this"
    )
    await insert_personal_memory_store(
        db_session,
        tenant_id=tenant.id,
        agent_id=uuid.uuid4(),
        account_id=me.id,
        memory_store_id=personal.id,
    )
    conn = await connections.create_connection(
        db_session, tenant_id=tenant.id, key="docs", name="Docs", url="https://docs.example.com/mcp",
        sign_in="person", signed_server=None, added_by=None,
    )  # fmt: skip
    for account in (me, other):
        await connector_tokens.upsert_connector_token(
            db_session, tenant_id=tenant.id, account_id=account.id, agent_id=conn.id,
            server_url=conn.url, access_token_encrypted=b"t", refresh_token_encrypted=None,
            token_endpoint="https://auth.example.com/token", client_id="c",
            client_secret_encrypted=None, token_endpoint_auth_method="none", scope=None,
            resource=None, expires_at=None, refresh_owner="daimon", now=datetime.now(UTC),
        )  # fmt: skip
    await db_session.commit()
    runtime = cast(
        McpRuntime, SimpleNamespace(session_factory=db_session_factory, client=memory_client)
    )
    auth = dataclasses.replace(make_auth(admin=False), tenant_id=tenant.id, account_id=me.id)

    result = await tool._list_impl(runtime, auth)
    assert not hasattr(result, "memory"), "stored note paths are never part of the list"
    assert len(result.memory_agents) == 1 and result.memory_agents[0].name == "Removed agent"
    assert opened == [], "listing personal data does not open the memory store"
    listed = result.connections
    with pytest.raises(ToolError):
        await tool._disconnect_impl(runtime, auth, kind="connection", key="docs")
    out = await tool._disconnect_impl(runtime, auth, kind="connection", key=listed[0].key)

    assert listed == [tool.MyConnection("connection", "Docs", str(conn.id))]
    assert out == tool.MyDataChange("disconnected", 1)
    assert (await tool._list_impl(runtime, auth)).connections == []
    assert await connector_tokens.has_token(db_session, agent_id=conn.id, account_id=other.id)


async def test_disconnect_when_connected_then_counts(monkeypatch, card_confirmed):
    async def one(*_a, **_k):
        return 1

    monkeypatch.setattr(tool.profile, "disconnect_token", one)
    out = await tool._disconnect_impl(fake_runtime(), make_auth(), kind="microsoft")
    assert (out.action, out.removed) == ("disconnected", 1), "a disconnect reports what went"
