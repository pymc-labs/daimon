"""Removing an agent's shared MCP token removes its copy from every vault of the agent."""

from __future__ import annotations

import uuid

import pytest
from daimon.core.agent_mcp_credentials import (
    SharedTokenCopiesLeftError,
    forget_mirrored_mcp_token,
    mirror_stored_credentials,
    remove_agent_mcp_token,
    resolve_agent_mcp_credentials,
    save_agent_mcp_credential,
)
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.mux_backend import resource_scope
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account
from daimon.testing.mcp_sign_ins import SIGN_IN_URL, SignInVaults
from mux.testing.drivers.anthropic.ma import MARouter, list_response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.parametrize("outcome", ["removed", "a copy is stuck", "no Anthropic key"])
async def test_a_removed_shared_key_leaves_no_copy_or_says_so(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    outcome: str,
) -> None:
    account = await make_account(db_session)
    await db_session.commit()
    fernet, vaults, agent_id = make_fernet(), SignInVaults(), uuid.uuid4()
    client = vaults.client()
    key = {
        "sessionmaker": committing_sessionmaker,
        "tenant_id": account.tenant_id,
        "agent_id": agent_id,
    }
    await save_agent_mcp_credential(
        **key, fernet=fernet, mcp_server_url=SIGN_IN_URL, plaintext_token="shared"
    )
    server = {"server_name": "docs", "public_url": None, "door_names": frozenset[str]()}
    vaults.hold(account.id, agent_id, kind="static_bearer")
    vault_id = next(iter(vaults.vaults))
    if outcome == "a copy is stuck":
        vaults.refused = {vault_id}
        with pytest.raises(SharedTokenCopiesLeftError):
            await remove_agent_mcp_token(client, **key, **server, mcp_server_url=SIGN_IN_URL)
        vaults.refused = set()
        assert await resolve_agent_mcp_credentials(**key, fernet=fernet) == (), (
            "Daimon's own copy went first, so nothing hands the token out again"
        )
    if outcome == "no Anthropic key":
        keyless = client.with_options(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)
        await remove_agent_mcp_token(keyless, **key, **server, mcp_server_url=SIGN_IN_URL)
        assert vaults.calls == 0, "with no key there is no vault to ask"
        assert await resolve_agent_mcp_credentials(**key, fernet=fernet) == ()
        return

    await remove_agent_mcp_token(client, **key, **server, mcp_server_url=SIGN_IN_URL + "/")
    await mirror_stored_credentials(
        client,
        **key,
        fernet=fernet,
        lock_account_id=account.id,
        vault_id=vault_id,
        scope=resource_scope(tenant_id=str(account.tenant_id), account_id=str(account.id)),
    )
    assert vaults.credentials == {}, "gone, and the next Claude turn does not put it back"


async def test_a_claude_turn_alone_never_drops_the_copy_of_a_removed_token(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    """Why the removal itself must clear the vaults."""
    account = await make_account(db_session)
    await db_session.commit()
    vaults, agent_id = SignInVaults(), uuid.uuid4()
    copy = vaults.hold(account.id, agent_id, kind="static_bearer")
    await mirror_stored_credentials(
        vaults.client(),
        sessionmaker=committing_sessionmaker,
        fernet=make_fernet(),
        tenant_id=account.tenant_id,
        agent_id=agent_id,
        lock_account_id=account.id,
        vault_id=next(iter(vaults.vaults)),
        scope=resource_scope(tenant_id=str(account.tenant_id), account_id=str(account.id)),
    )
    assert list(vaults.credentials) == [copy]


async def test_a_vault_that_goes_while_it_is_read_counts_as_cleared(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    account = await make_account(db_session)
    await db_session.commit()
    listed, agent_id = SignInVaults(), uuid.uuid4()
    listed.hold(account.id, agent_id, kind="static_bearer")
    router = MARouter()  # the first route that matches answers: it still lists the vault
    router.add("GET", "/v1/vaults", lambda _r, _m: list_response(list(listed.vaults.values())))
    vaults = SignInVaults(router)
    failed = await forget_mirrored_mcp_token(
        vaults.client(),
        sessionmaker=committing_sessionmaker,
        tenant_id=account.tenant_id,
        agent_id=agent_id,
        mcp_server_url=SIGN_IN_URL,
    )
    assert vaults.calls == 1, "it asked for the credentials of a vault that is gone"
    assert failed == (), "nothing is left in it"
