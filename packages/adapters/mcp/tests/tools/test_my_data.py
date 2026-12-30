"""The caller's own data tools: only a person, only their own, counts as data."""

import dataclasses
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import cast

import pytest
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import my_data as tool
from daimon.core.stores import connections, connector_tokens
from daimon.testing.factories import make_account, make_tenant
from fastmcp.exceptions import ToolError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .parity_fakes import fake_runtime, make_auth


@pytest.fixture(autouse=True)
def card_confirmed(monkeypatch):
    """These tests cover the data calls; `test_card_gate` covers the person's card."""

    async def confirmed(*_a, **_k):
        return None

    monkeypatch.setattr(tool, "require_card", confirmed)


@pytest.mark.parametrize("extra", [{"foreign_home_id": "other-org"}, {"agent_id": uuid.uuid4()}])
async def test_forget_when_not_a_person_then_refused(extra, monkeypatch):
    called = []

    async def fake(*_a, **_k):
        called.append(1)
        return 1

    monkeypatch.setattr(tool.profile, "forget_personal_memory", fake)
    with pytest.raises(ToolError):
        await tool._forget_impl(fake_runtime(), make_auth(**extra), str(uuid.uuid4()))
    assert not called, "a refused caller must not reach the core call"


async def test_forget_when_person_then_scoped_to_their_account(monkeypatch):
    seen = {}

    async def fake(_session, _client, **kwargs):
        seen.update(kwargs)
        return 3

    monkeypatch.setattr(tool.profile, "forget_personal_memory", fake)
    auth, agent = make_auth(admin=False), uuid.uuid4()
    out = await tool._forget_impl(fake_runtime(), auth, str(agent))
    assert (out.action, out.removed) == ("forgot_memory", 3), "the count of removed files is data"
    assert seen["account_id"] == auth.account_id and seen["agent_id"] == agent, (
        "the call is scoped to the caller's own account"
    )


async def test_disconnect_when_nothing_connected_then_tool_error(monkeypatch):
    async def none(*_a, **_k):
        return 0

    monkeypatch.setattr(tool.profile, "disconnect_token", none)
    with pytest.raises(ToolError):
        await tool._disconnect_impl(fake_runtime(), make_auth(), kind="slack")


async def test_a_person_ends_their_own_sign_in_to_a_connection(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
):
    from daimon.core.stores.agent_memory_stores import insert_personal_memory_store
    from mux.testing.drivers.anthropic.ma import (
        FakeMemoryStoreState,
        build_fake_anthropic,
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

    memory_client = build_fake_anthropic(handler)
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
    assert not hasattr(result, "memory"), "stored notes are never part of the list"
    assert opened == [], "listing personal data does not open the memory store"
    listed = result.connections
    with pytest.raises(ToolError):
        await tool._disconnect_impl(runtime, auth, kind="connection", key="docs")
    out = await tool._disconnect_impl(runtime, auth, kind="connection", key=listed[0].key)

    assert listed == [tool.MyConnection("connection", "Docs", str(conn.id))]
    assert out == tool.MyDataChange("disconnected", 1)
    assert (await tool._list_impl(runtime, auth)).connections == []
    assert await connector_tokens.has_token(db_session, agent_id=conn.id, account_id=other.id)


async def test_disconnect_when_connected_then_counts(monkeypatch):
    async def one(*_a, **_k):
        return 1

    monkeypatch.setattr(tool.profile, "disconnect_token", one)
    out = await tool._disconnect_impl(fake_runtime(), make_auth(), kind="microsoft")
    assert (out.action, out.removed) == ("disconnected", 1), "a disconnect reports what went"
