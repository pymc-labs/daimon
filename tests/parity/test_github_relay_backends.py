"""Executable record: `github` reaches the agent's repositories through Daimon's router
on every backend whose connectors run through the relay (OpenAI, Gemini, self-hosted).

A self-hosted harness gets only its turn's Daimon credential. The relay opens a router
bearer for that one credential and its requester, keeps it, and the turn's end closes it.
"""

from __future__ import annotations

import datetime as dt
import inspect
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.connector_relay import (
    CONNECTOR_ROUTE,
    RelayTurn,
    TurnRouters,
    build_connector_relay,
    relay_turn,
    route_github,
)
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core import github_turn_router
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    GithubAppSettings,
    McpSettings,
    Settings,
)
from daimon.core.connector_relay import harness_connectors
from daimon.core.github_credentials import encrypt_token
from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL, github_router_url
from daimon.core.mcp_tool_call import INTERACTIVE_LIMITS, McpToolSession, mcp_tool_session
from daimon.core.mux_backend import resource_scope
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import connector_tokens, github_router_sessions
from daimon.core.stores.domain import Role
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.stores.turn_origins import create_origin
from daimon.core.turn import selfhosted_deployment
from daimon.core.turn.selfhosted_tools import mint_turn_mcp_authorization
from daimon.core.turn.template_mcp import TemplateMCPCredential, end_turn_credential
from daimon.core.turn_origin import current_execution_origin_id
from daimon.testing.connection_server import ConnectionServer, public_address, tool
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import (
    make_account,
    make_agent_github_grant,
    make_github_app_installation,
    make_tenant,
    make_tenant_github_repo,
)
from daimon.testing.github_api import GitHubUsers
from daimon.testing.ma import no_agents
from mux.contracts.ids import ModelRef, Scope
from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Route

_SECRET = b"s" * 32
_PUBLIC = "https://daimon.example.com/mcp"
_APP = GithubAppSettings().model_copy(update={"app_id": "1", "private_key": SecretStr("key")})
_SPEC = AgentSpec(
    name="coder",
    model=ModelRef(provider="selfhosted", id="gateway/model"),
    tools=(ToolSpec(name="github", kind="mcp_toolset"),),
    mcp_servers=(MCPConnection(name="github", url=GITHUB_COPILOT_MCP_URL),),
)


def test_a_self_hosted_harness_reaches_github_through_the_relay_and_router() -> None:
    """The harness mounts `github` at the relay (no GitHub token), which calls the router."""
    relayed = harness_connectors(_SPEC)
    assert list(relayed) == ["github"], "the harness reaches `github` only through the relay"
    assert route_github(relayed, _APP, _PUBLIC)["github"].url == github_router_url(_PUBLIC)


@pytest.mark.parametrize(
    "ending",
    [
        pytest.param(TemplateMCPCredential, id="openai-gemini"),
        pytest.param(selfhosted_deployment.build_selfhosted_runtime, id="selfhosted"),
    ],
)
def test_every_relayed_turn_ends_its_credential_and_router_alike(ending: object) -> None:
    """One helper revokes the turn credential and closes the router it opened."""
    assert "end_turn_credential(" in inspect.getsource(cast("Any", ending))


async def _fake_app_access(monkeypatch: pytest.MonkeyPatch) -> None:
    """The agent has repository access; GitHub's token API is not called."""

    async def grants(*_: object, **__: object) -> tuple[object, ...]:
        return (object(),), None, None, ()

    async def prepare(*_: object, **__: object) -> object:
        return SimpleNamespace(tokens=("ghs_fake",))

    async def finish(*_: object, **__: object) -> None:
        return None

    monkeypatch.setattr(github_turn_router, "effective_app_grant_view", grants)
    monkeypatch.setattr(github_turn_router, "prepare_app_access", prepare)
    monkeypatch.setattr(github_turn_router, "finish_app_delivery", finish)


async def _harness(
    sessions: async_sessionmaker[AsyncSession], spec: AgentSpec, *, people: int
) -> tuple[list[tuple[str, RelayTurn]], DaimonJWTVerifier]:
    """A self-hosted turn of each of `people` with an agent of `spec`: the credential the harness
    gets, and the turn as the relay reads it."""
    now = dt.datetime.now(dt.UTC)
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="guild-1")
        accounts = [await make_account(session, tenant=tenant) for _ in range(people)]
    records = SelfHostedAgents(sessions)
    owner = resource_scope(tenant_id=str(tenant.id), account_id=str(accounts[0].id))
    harness = await records.create(owner, spec, key="coder")
    verifier = DaimonJWTVerifier(secret=_SECRET, sessionmaker=sessions)

    async def harness_turn(account_id: uuid.UUID, thread: str) -> tuple[str, RelayTurn]:
        async with sessions.begin() as session:
            origin = await create_origin(
                session,
                tenant_id=tenant.id,
                account_id=account_id,
                platform="discord",
                parent_channel_id="channel-1",
                thread_id=thread,
                responder_ma_agent_id=harness.ref.id,
                responder_name="coder",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=Role.USER,
                expires_at=now + dt.timedelta(hours=1),
                now=now,
                sender_foreign=False,
                shared_channel=False,
                attended=True,
            )
        reset = current_execution_origin_id.set(origin.id)
        try:
            minted = await mint_turn_mcp_authorization(
                sessions,
                scope=Scope(
                    tenant_id=str(tenant.id),
                    account_id=str(account_id),
                    principal_id="user-1",
                    authorization_id="admitted",
                ),
                agent=harness.ref,
                agents=records,
                secret=_SECRET,
                deadline_s=300,
                now=now,
            )
        finally:
            current_execution_origin_id.reset(reset)
        bearer = minted.header.get_secret_value().removeprefix("Bearer ")
        access = await verifier.verify_token(bearer)
        turn = relay_turn(access.claims) if access is not None else None
        assert turn is not None and not turn.carded, "an uncarded harness credential"
        assert turn.token_jti == minted.jti
        return bearer, turn

    turns = [await harness_turn(each.id, f"thread-{n}") for n, each in enumerate(accounts)]
    return turns, verifier


async def test_a_self_hosted_turns_router_is_its_own_and_ends_with_the_turn(
    committing_sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = committing_sessionmaker
    await _fake_app_access(monkeypatch)
    fernet = make_fernet()
    settings = SimpleNamespace(
        github_app=GithubAppSettings(app_id="1", private_key=SecretStr("unused"))
    )
    routers = TurnRouters(sessions, cast("Any", settings))
    ((first_credential, first), (_, second)), verifier = await _harness(sessions, _SPEC, people=2)
    first_router = await routers.bearer(first, fernet)
    second_router = await routers.bearer(second, fernet)
    assert first_router and second_router and first_router != second_router, "one per turn"
    assert await routers.bearer(first, fernet) == first_router, "opened once per turn"
    async with sessions() as session:
        for router, turn in ((first_router, first), (second_router, second)):
            record = await github_router_sessions.verify(session, bearer=router)
            assert record is not None and record.account_id == turn.requester, "its requester"
            assert record.ma_session_id == github_turn_router.turn_session_id(
                cast("uuid.UUID", turn.token_jti)
            ), "bound to its turn's credential"
            assert turn.expires_at is not None and record.expires_at <= turn.expires_at

    # The turn ends: the harness's credential and the router bearer both stop working.
    request = SimpleNamespace(
        deps=SimpleNamespace(sessionmaker=sessions, fernet=fernet),
        now=lambda: dt.datetime.now(dt.UTC),
    )
    await end_turn_credential(cast("Any", request), cast("uuid.UUID", first.token_jti))
    assert await verifier.verify_token(first_credential) is None, "the relay refuses it"
    async with sessions() as session:
        assert await github_router_sessions.verify(session, bearer=first_router) is None
        assert await github_router_sessions.verify(session, bearer=second_router) is not None, (
            "another person's turn keeps its own router"
        )
    assert await TurnRouters(sessions, cast("Any", settings)).bearer(first, fernet) is None, (
        "a finished turn never gets a router again"
    )


@pytest.mark.parametrize("with_app", [False, True])
async def test_only_the_app_changes_which_key_a_saved_router_address_is_called_with(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    with_app: bool,
) -> None:
    """An agent that has the router's address in another spelling, and a key saved for it: without
    the App it is called there with that key, and with the App at the router with the turn's own."""
    sessions, fernet = committing_sessionmaker, make_fernet()
    github = GitHubUsers(logins={}, installations={}, permissions={})

    async def edge(_: httpx.AsyncHTTPTransport, request: httpx.Request) -> httpx.Response:
        assert request.url.host == "api.github.com", request.url
        return await httpx.MockTransport(github).handle_async_request(request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", edge)
    saved = "https://DAIMON.example.com/github/mcp/"
    spec = _SPEC.model_copy(update={"mcp_servers": (MCPConnection(name="github", url=saved),)})
    ((credential, turn),), verifier = await _harness(sessions, spec, people=1)
    now = dt.datetime.now(dt.UTC)
    async with sessions.begin() as session:
        await connector_tokens.upsert_connector_token(
            session,
            tenant_id=turn.tenant_id,
            account_id=turn.requester,
            agent_id=turn.agent_id,
            server_url=saved,
            access_token_encrypted=encrypt_token(fernet, "saved-key"),
            refresh_token_encrypted=None,
            token_endpoint="https://auth.example.com/token",
            client_id="cid",
            client_secret_encrypted=None,
            token_endpoint_auth_method="none",
            scope=None,
            resource=None,
            expires_at=now + dt.timedelta(hours=1),
            refresh_owner="daimon",
            now=now,
        )
        if with_app:
            await make_github_app_installation(
                session,
                installation_id=771,
                account_login="acme",
                repo_full_names=["acme/app"],
                github_repo_full_names=["acme/app"],
            )
            await make_tenant_github_repo(
                session,
                tenant_id=turn.tenant_id,
                repo_id=101,
                full_name="acme/app",
                installation_id=771,
            )
            await make_agent_github_grant(
                session, tenant_id=turn.tenant_id, agent_id=turn.agent_id, repo_id=101
            )
    opened: list[tuple[str, str | None]] = []

    @asynccontextmanager
    async def open_session(url: str, bearer: str | None) -> AsyncIterator[McpToolSession]:
        opened.append((url, bearer))
        async with mcp_tool_session(
            url, bearer, resolve=public_address, limits=INTERACTIVE_LIMITS,
            transport=httpx.MockTransport(ConnectionServer(tools=[tool("read", reads=True)])),
        ) as upstream:  # fmt: skip
            yield upstream

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048).private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    github_app = GithubAppSettings(app_id="1001", private_key=SecretStr(key.decode()))
    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(jwt_secret=SecretStr(_SECRET.decode()), public_url=HttpUrl(_PUBLIC)),
        features={"mcp_connector_relay": "on"},
    ).model_copy(update={"github_app": github_app if with_app else GithubAppSettings()})
    runtime = McpRuntime(sessions, no_agents(), settings, DeploymentDefault(), fernet=fernet)
    relay = build_connector_relay(runtime, verifier, _PUBLIC, open_session=open_session)
    app = Starlette(routes=[Route("/mcp" + CONNECTOR_ROUTE, relay.handle, methods=["POST"])])
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://daimon.example.com"
    ) as http:
        answer = await http.post(
            "/mcp/connectors/github",
            headers={"Authorization": f"Bearer {credential}"},
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
        )
    assert [each["name"] for each in answer.json()["result"]["tools"]] == ["read"]
    ((url, bearer),) = opened
    if not with_app:
        assert (url, bearer) == ("https://DAIMON.example.com/github/mcp/", "saved-key")
        assert github.seen == []
        return
    assert url == "https://daimon.example.com/github/mcp" and bearer is not None
    async with sessions() as session:
        record = await github_router_sessions.verify(session, bearer=bearer)
    assert record is not None and record.account_id == turn.requester, "the turn's own bearer"
    assert [(at, repos) for at, repos, _ in github.mints] == [(771, (101,))], "its repository's"
