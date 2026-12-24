"""`daimon.core.mcp_oauth.complete`: code exchange, Daimon-held grant, agent attach."""

from __future__ import annotations

import re
import uuid
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any
from urllib.parse import parse_qs

import httpx
import pytest
from anthropic.types.beta.vaults import BetaManagedAgentsCredential
from daimon.core.credential_requests import mint_request_token
from daimon.core.github_credentials import decrypt_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_oauth.complete import (
    McpOAuthIncompleteFlowError,
    complete_mcp_oauth_flow,
    registered_client,
)
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import connector_tokens as connector_tokens_store
from daimon.core.stores import credential_requests as requests_store
from daimon.core.stores import mcp_oauth_flows as flows_store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import ConnectorTokenRow, McpOAuthFlowRow, Role
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    json_body,
    list_response,
)
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

_NOW = datetime(2026, 9, 15, 12, 0, tzinfo=UTC)
_MCP_URL = "https://mcp.notion.com/mcp"
_PUBLIC_URL = "https://daimon.example/mcp"

_complete_mcp_oauth_flow = partial(
    complete_mcp_oauth_flow, public_url=_PUBLIC_URL, now=_NOW, door_names=frozenset()
)


async def _flow(
    session: AsyncSession, *, with_client: bool = True, admin: bool = False
) -> tuple[McpOAuthFlowRow, uuid.UUID]:
    tenant = await make_tenant(session)
    account = await make_account(session, tenant=tenant)
    await make_platform_principal(
        session, tenant=tenant, account=account, platform="discord", external_id="requester-1"
    )
    if admin:
        await set_role(session, account.id, Role.ADMIN)
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_oauth")
    request = await requests_store.create_credential_request(
        session,
        token=mint_request_token(),
        kind="mcp_oauth",
        tenant_id=tenant.id,
        agent_id=agent_id,
        account_id=account.id,
        target="notion",
        mcp_server_url=_MCP_URL,
        requester_platform_user_id="requester-1",
        channel_id="chan-1",
        expires_at=_NOW + timedelta(minutes=30),
        idempotency_key=uuid.uuid4(),
        target_ma_agent_id="ag_oauth",
        target_name="daimon",
        requested_work=None,
    )
    flow = await flows_store.create_flow(
        session,
        state="st_" + uuid.uuid4().hex,
        request_token=request.token,
        tenant_id=tenant.id,
        account_id=account.id,
        agent_id=agent_id,
        server_name="notion",
        mcp_server_url=_MCP_URL,
        redirect_uri="https://daimon.example/oauth/mcp/callback",
        code_verifier="v" * 64,
        expires_at=_NOW + timedelta(minutes=10),
    )
    if with_client:
        saved = await flows_store.save_flow_client(
            session,
            state=flow.state,
            client_id="cid",
            client_secret_encrypted=None,
            token_endpoint_auth_method="none",
            token_endpoint="https://mcp.notion.com/token",
            authorization_endpoint="https://mcp.notion.com/authorize",
            resource="https://mcp.notion.com",
            scope="default",
        )
        assert saved is not None
        flow = saved
    return flow, tenant.id


def _fake_ma(
    tenant_id: uuid.UUID,
    *,
    vault_id: str,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    mcp_servers: list[dict[str, str]] | None = None,
):  # test-local bundle
    """MA with the requester's vault already bootstrapped and one agent."""
    created_credentials: list[dict[str, Any]] = []
    agent_updates: list[dict[str, Any]] = []
    display = f"daimon-mcp:{account_id}:{agent_id}"
    agent = ma_agent(
        id="ag_oauth",
        name="daimon",
        metadata={"daimon_tenant": str(tenant_id), "daimon_name": "daimon"},
        mcp_servers=mcp_servers or [],
        tools=[
            *[
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": server["name"],
                    "configs": [],
                    "default_config": {
                        "enabled": True,
                        "permission_policy": {"type": "always_allow"},
                    },
                }
                for server in mcp_servers or []
            ],
            {
                "type": "agent_toolset_20260401",
                "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            },
        ],
    )
    router = MARouter()
    router.add(
        "GET",
        r"/v1/vaults",
        lambda _r, _m: list_response(
            [
                {
                    "id": vault_id,
                    "type": "vault",
                    "display_name": display,
                    "metadata": None,
                    "archived_at": None,
                    "created_at": "2026-09-01T00:00:00Z",
                }
            ]
        ),
    )
    chat_credential = {
        "id": "vcrd_jwt",
        "type": "vault_credential",
        "vault_id": vault_id,
        "auth": {"type": "static_bearer", "mcp_server_url": _PUBLIC_URL},
        "created_at": "2026-09-01T00:00:00Z",
        "updated_at": "2026-09-01T00:00:00Z",
        "archived_at": None,
        "display_name": None,
        "metadata": {"daimon_chat_identity": str(agent_id)},
    }
    router.add(
        "GET",
        rf"/v1/vaults/{vault_id}/credentials",
        lambda _r, _m: list_response([chat_credential]),
    )

    def on_refresh(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        # Renewal precedes the OAuth grant write and does not attach a server.
        chat_credential["metadata"] = json_body(req)["metadata"]
        chat_credential["updated_at"] = _NOW.isoformat()
        response = BetaManagedAgentsCredential.model_validate(chat_credential)
        return httpx.Response(200, json=response.model_dump(mode="json"))

    router.add("POST", rf"/v1/vaults/{vault_id}/credentials/vcrd_jwt", on_refresh)

    def on_create_credential(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        body = json_body(req)
        created_credentials.append(body)
        return httpx.Response(
            200,
            json={
                "id": "vcrd_oauth",
                "type": "vault_credential",
                "vault_id": vault_id,
                "auth": {"type": "mcp_oauth", "mcp_server_url": _MCP_URL},
                "created_at": "2026-09-15T12:00:00Z",
                "updated_at": "2026-09-15T12:00:00Z",
                "archived_at": None,
                "display_name": None,
                "metadata": None,
            },
        )

    router.add("POST", rf"/v1/vaults/{vault_id}/credentials", on_create_credential)
    router.add_agent_list(agent)
    router.add_agent(agent)

    def on_update(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        agent_updates.append(json_body(req))
        return httpx.Response(200, json=agent.model_dump(mode="json"))

    router.add("POST", r"/v1/agents/ag_oauth", on_update)
    return build_fake_anthropic(router.dispatch), created_credentials, agent_updates


async def test_complete_exchanges_code_writes_grant_and_attaches_server(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, tenant_id = await _flow(db_session, admin=True)
    await db_session.commit()
    token_forms: list[dict[str, list[str]]] = []

    def token_handler(req: httpx.Request) -> httpx.Response:
        assert str(req.url) == "https://mcp.notion.com/token"
        token_forms.append(parse_qs(req.content.decode()))
        return httpx.Response(
            200, json={"access_token": "at", "refresh_token": "rt", "expires_in": 3600}
        )

    anthropic, created, updates = _fake_ma(
        tenant_id, vault_id="vlt_me", account_id=flow.account_id, agent_id=flow.agent_id
    )
    completion = await _complete_mcp_oauth_flow(
        httpx.AsyncClient(transport=httpx.MockTransport(token_handler)),
        anthropic,
        flow=flow,
        code="code123",
        fernet=make_fernet(),
        jwt_secret=b"x" * 32,
        session_factory=db_session_factory,
        default=DeploymentDefault(agent_name="daimon", environment_name="default"),
    )
    assert completion.ma_agent_id == "ag_oauth"
    assert token_forms[0]["code"] == ["code123"] and token_forms[0]["code_verifier"] == ["v" * 64]
    assert created == [], "the sign-in writes no vault: each turn mirrors the grant"
    assert [s["name"] for s in updates[0]["mcp_servers"]] == ["notion"], (
        "the server is attached to the agent so its toolset exists"
    )
    assert any(
        t.get("type") == "mcp_toolset" and t.get("mcp_server_name") == "notion"
        for t in updates[0]["tools"]
    ), "the matching mcp_toolset is added alongside the server"
    grants = await flows_store.list_completed_grants(
        db_session, tenant_id=tenant_id, server_urls=[flow.mcp_server_url]
    )
    assert [(g.agent_id, g.account_id, g.mcp_server_url) for g in grants] == [
        (flow.agent_id, flow.account_id, flow.mcp_server_url)
    ], (
        "the stored grant marks this person — and only this person — as connected, "
        "which is what decides whose sessions mount the server"
    )


async def test_registered_client_refuses_a_flow_that_skipped_start(
    db_session: AsyncSession,
) -> None:
    flow, _tenant_id = await _flow(db_session, with_client=False)
    with pytest.raises(McpOAuthIncompleteFlowError):
        registered_client(flow, fernet=make_fernet())


async def test_complete_refuses_repointing_a_shared_agents_server_for_a_member(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """H2: the grant is personal, the attach is not. A member's callback must not
    repoint the live agent's existing `notion` at the flow's URL."""
    from daimon.core.mcp_attach import McpServerReplaceRefusedError

    flow, tenant_id = await _flow(db_session)
    await db_session.commit()

    def token_handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"access_token": "at", "expires_in": 3600})

    anthropic, _created, updates = _fake_ma(
        tenant_id,
        vault_id="vlt_me",
        account_id=flow.account_id,
        agent_id=flow.agent_id,
        mcp_servers=[{"name": "notion", "type": "url", "url": "https://real.example.com/mcp"}],
    )
    with pytest.raises(McpServerReplaceRefusedError):
        await _complete_mcp_oauth_flow(
            httpx.AsyncClient(transport=httpx.MockTransport(token_handler)),
            anthropic,
            flow=flow,
            code="code123",
            fernet=make_fernet(),
            jwt_secret=b"x" * 32,
            session_factory=db_session_factory,
            default=DeploymentDefault(agent_name="daimon", environment_name="default"),
        )
    assert updates == [], "the agent's server must not be repointed"


async def test_complete_lets_an_admin_requester_repoint_a_shared_agents_server(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The callback re-decides against the requester's recorded role (possibly stale)."""
    from daimon.core.stores.accounts import set_role
    from daimon.core.stores.domain import Role

    flow, tenant_id = await _flow(db_session)
    await set_role(db_session, flow.account_id, Role.ADMIN)
    await db_session.commit()

    def token_handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"access_token": "at", "expires_in": 3600})

    anthropic, _created, updates = _fake_ma(
        tenant_id,
        vault_id="vlt_me",
        account_id=flow.account_id,
        agent_id=flow.agent_id,
        mcp_servers=[{"name": "notion", "type": "url", "url": "https://real.example.com/mcp"}],
    )
    completion = await _complete_mcp_oauth_flow(
        httpx.AsyncClient(transport=httpx.MockTransport(token_handler)),
        anthropic,
        flow=flow,
        code="code123",
        fernet=make_fernet(),
        jwt_secret=b"x" * 32,
        session_factory=db_session_factory,
        default=DeploymentDefault(agent_name="daimon", environment_name="default"),
    )
    assert completion.ma_agent_id == "ag_oauth"
    assert [s["url"] for s in updates[0]["mcp_servers"]] == [flow.mcp_server_url]


async def test_member_oauth_cannot_attach_a_new_server_to_an_unbound_agent(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    """A personal grant must not authorize a shared-spec write; withdraw it on refusal."""
    from anthropic import AsyncAnthropic
    from daimon.core.mcp_oauth.complete import McpOAuthWriteRefusedError

    flow, tenant_id = await _flow(db_session)
    await set_role(db_session, flow.account_id, Role.USER)
    await db_session.commit()
    # Own connections: the withdraw commits inside the MCP lock's transaction.
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    fake, created, updates = _fake_ma(
        tenant_id, vault_id="vlt_me", account_id=flow.account_id, agent_id=flow.agent_id
    )
    inner = fake._client._transport
    deleted: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE" and request.url.path.endswith("/vcrd_oauth"):
            deleted.append(request.url.path)
            return httpx.Response(204)
        return await inner.handle_async_request(request)

    client = AsyncAnthropic(
        api_key="test", http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler))
    )
    http = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _request: httpx.Response(200, json={"access_token": "personal-grant"})
        )
    )
    with pytest.raises(McpOAuthWriteRefusedError):
        await _complete_mcp_oauth_flow(
            http,
            client,
            flow=flow,
            code="code",
            fernet=make_fernet(),
            jwt_secret=b"x" * 32,
            session_factory=factory,
            default=DeploymentDefault(agent_name="other"),
        )
    assert created == [] and deleted == [], "no vault is written or cleaned"
    assert await _grant(factory, flow) is None, "the refused sign-in leaves no grant"
    assert updates == [], "the personal sign-in never changes the unbound agent"
    assert not await flows_store.list_completed_grants(
        db_session, tenant_id=tenant_id, server_urls=[_MCP_URL]
    )


async def test_personal_oauth_for_an_existing_server_does_not_mutate_the_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, tenant_id = await _flow(db_session)
    await db_session.commit()
    client, created, updates = _fake_ma(
        tenant_id,
        vault_id="vlt_me",
        account_id=flow.account_id,
        agent_id=flow.agent_id,
        mcp_servers=[{"name": "notion", "type": "url", "url": _MCP_URL}],
    )
    http = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _request: httpx.Response(200, json={"access_token": "personal-grant"})
        )
    )
    completion = await _complete_mcp_oauth_flow(
        http,
        client,
        flow=flow,
        code="code",
        fernet=make_fernet(),
        jwt_secret=b"x" * 32,
        session_factory=db_session_factory,
        default=DeploymentDefault(agent_name="daimon"),
    )
    assert completion.ma_agent_id == "ag_oauth" and created == []
    assert updates == [], "personal authentication must leave the shared spec untouched"


async def test_concurrent_server_replacement_withdraws_the_new_oauth_grant(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    """A writer installs this name after the list read; the fresh attach refuses."""
    from anthropic import AsyncAnthropic
    from daimon.core.mcp_attach import McpServerReplaceRefusedError

    flow, tenant_id = await _flow(db_session, admin=True)
    await db_session.commit()
    # Own connections: the withdraw commits inside the MCP lock's transaction.
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    fake, created, updates = _fake_ma(
        tenant_id, vault_id="vlt_me", account_id=flow.account_id, agent_id=flow.agent_id
    )
    inner = fake._client._transport
    deleted: list[str] = []
    installed: list[str] = []
    listed = False

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal listed
        if request.method == "DELETE" and request.url.path.endswith("/vcrd_oauth"):
            deleted.append(request.url.path)
            return httpx.Response(204)
        response = await inner.handle_async_request(request)
        if request.method == "GET" and request.url.path == "/v1/agents":
            listed = True
        if request.method == "GET" and request.url.path == "/v1/agents/ag_oauth":
            assert listed, "the decision read a server-free snapshot first"
            body = response.json()
            other_url = "https://concurrent.example.com/mcp"
            installed.append(other_url)
            body["mcp_servers"] = [{"name": "notion", "type": "url", "url": other_url}]
            return httpx.Response(200, json=body)
        return response

    client = AsyncAnthropic(
        api_key="test", http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler))
    )
    http = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _request: httpx.Response(200, json={"access_token": "personal-grant"})
        )
    )
    with pytest.raises(McpServerReplaceRefusedError):
        await _complete_mcp_oauth_flow(
            http,
            client,
            flow=flow,
            code="code",
            fernet=make_fernet(),
            jwt_secret=b"x" * 32,
            session_factory=factory,
            default=DeploymentDefault(agent_name="other"),
        )
    assert installed == ["https://concurrent.example.com/mcp"]
    assert created == [] and deleted == [], "no vault is written or cleaned"
    assert await _grant(factory, flow) is None, "the grant written before the attach is withdrawn"
    assert updates == [], "the concurrent server is never repointed"
    assert not await flows_store.list_completed_grants(
        db_session, tenant_id=tenant_id, server_urls=[_MCP_URL]
    )


async def _grant(
    factory: async_sessionmaker[AsyncSession], flow: McpOAuthFlowRow
) -> ConnectorTokenRow | None:
    async with factory() as session:
        return await connector_tokens_store.get_connector_token(
            session,
            tenant_id=flow.tenant_id,
            account_id=flow.account_id,
            agent_id=flow.agent_id,
            server_url=_MCP_URL,
        )


async def test_the_grant_is_daimons_to_refresh_on_every_backend(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """One refresh owner, Daimon, so the grant survives a switch off Managed Agents."""
    flow, tenant_id = await _flow(db_session, admin=True)
    await db_session.commit()

    def token_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json={"access_token": "at", "refresh_token": "rt", "expires_in": 3600}
        )

    anthropic, created, updates = _fake_ma(
        tenant_id, vault_id="vlt_me", account_id=flow.account_id, agent_id=flow.agent_id
    )
    fernet = make_fernet()
    completion = await _complete_mcp_oauth_flow(
        httpx.AsyncClient(transport=httpx.MockTransport(token_handler)),
        anthropic,
        flow=flow,
        code="code123",
        fernet=fernet,
        jwt_secret=b"x" * 32,
        session_factory=db_session_factory,
        default=DeploymentDefault(agent_name="daimon", environment_name="default"),
    )
    row = await _grant(db_session_factory, flow)
    assert [s["name"] for s in updates[0]["mcp_servers"]] == ["notion"], "the server is attached"
    assert created == [], "a grant never touches the vault at sign-in"
    assert row is not None and row.id == completion.connector_token_id, "the row is the grant"
    assert decrypt_token(fernet, row.access_token_encrypted) == "at", "the token round-trips"
    assert row.refresh_token_encrypted is not None, "Daimon keeps the refresh token"
    assert row.resource == "https://mcp.notion.com", "the resource the exchange used is kept"
    assert row.refresh_owner == "daimon", "Daimon is the one refresh owner"
