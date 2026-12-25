"""The caller's own data tools: only a person, only their own, counts as data."""

import uuid
from dataclasses import replace
from types import SimpleNamespace

import pytest
from daimon.adapters.mcp.connector_relay import RelayTurn, relay_token
from daimon.adapters.mcp.tools import my_data as tool
from daimon.core.connector_relay import Connector
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account
from daimon.testing.mcp_sign_ins import SIGN_IN_URL, SignInVaults, record_sign_in, store_token
from fastmcp.exceptions import ToolError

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
        await tool._disconnect_impl(
            fake_runtime(), make_auth(), kind="slack", agent_id=None, key=None
        )


async def test_disconnect_when_mcp_without_key_then_tool_error():
    with pytest.raises(ToolError):
        await tool._disconnect_impl(
            fake_runtime(), make_auth(), kind="mcp", agent_id=None, key=None
        )


async def test_disconnect_when_connected_then_counts(monkeypatch):
    async def one(*_a, **_k):
        return 1

    monkeypatch.setattr(tool.profile, "disconnect_token", one)
    out = await tool._disconnect_impl(
        fake_runtime(), make_auth(), kind="microsoft", agent_id=None, key=None
    )
    assert (out.action, out.removed) == ("disconnected", 1), "a disconnect reports what went"


@pytest.mark.parametrize("carded", [True, False], ids=["openai-or-gemini", "self-hosted"])
async def test_disconnect_an_mcp_sign_in_then_the_relay_has_no_key(
    db_session, committing_sessionmaker, carded
):
    account = await make_account(db_session)
    fernet, vaults, agent_id = make_fernet(), SignInVaults(), uuid.uuid4()
    owner = {"tenant_id": account.tenant_id, "account_id": account.id, "agent_id": agent_id}
    await record_sign_in(db_session, **owner)
    await store_token(db_session, fernet, **owner)
    await db_session.commit()
    vaults.hold(account.id, agent_id)
    turn = RelayTurn(
        **owner,
        chat_session_id="chat-1",
        platform="discord",
        external_id="guild-1",
        requester_account_id=None,
        held=False,
        confirmed_call_id=None,
        token_jti=None,
        carded=carded,
    )
    connector = Connector("docs", SIGN_IN_URL, "auto")
    assert await relay_token(committing_sessionmaker, fernet, turn, connector) == "own-at"

    out = await tool._disconnect_impl(
        SimpleNamespace(session_factory=committing_sessionmaker, client=vaults.client()),
        replace(make_auth(admin=False), account_id=account.id, tenant_id=account.tenant_id),
        kind="mcp",
        agent_id=str(agent_id),
        key=SIGN_IN_URL,
    )

    assert (out.action, out.removed) == ("disconnected", 1)
    assert await relay_token(committing_sessionmaker, fernet, turn, connector) is None
    assert vaults.credentials == {}, "the vault copy went too"
