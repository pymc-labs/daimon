"""Executable record: `github` reaches the agent's repositories through Daimon's router
on every backend whose connectors run through the relay (OpenAI, Gemini, self-hosted).

A self-hosted harness gets only its turn's Daimon credential. The relay opens a router
bearer for that one credential and its requester, keeps it, and the turn's end closes it.
"""

from __future__ import annotations

import datetime as dt
import inspect
import uuid
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.connector_relay import RelayTurn, TurnRouters, relay_turn, route_github
from daimon.core import github_turn_router
from daimon.core.config import GithubAppSettings
from daimon.core.connector_relay import harness_connectors
from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL, github_router_url
from daimon.core.mux_backend import resource_scope
from daimon.core.stores import github_router_sessions
from daimon.core.stores.domain import Role
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.stores.turn_origins import create_origin
from daimon.core.turn import selfhosted_deployment
from daimon.core.turn.selfhosted_tools import mint_turn_mcp_authorization
from daimon.core.turn.template_mcp import TemplateMCPCredential, end_turn_credential
from daimon.core.turn_origin import current_execution_origin_id
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
from mux.contracts.ids import ModelRef, Scope
from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_SECRET = b"s" * 32
_PUBLIC = "https://daimon.example.com/mcp"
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
    assert route_github(relayed, _PUBLIC)["github"].url == github_router_url(_PUBLIC)


@pytest.mark.parametrize(
    "ending",
    [
        pytest.param(TemplateMCPCredential.finalize, id="openai-gemini"),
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


async def test_a_self_hosted_turns_router_is_its_own_and_ends_with_the_turn(
    committing_sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = committing_sessionmaker
    await _fake_app_access(monkeypatch)
    now = dt.datetime.now(dt.UTC)
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="guild-1")
        people = [await make_account(session, tenant=tenant) for _ in range(2)]
    records = SelfHostedAgents(sessions)
    owner = resource_scope(tenant_id=str(tenant.id), account_id=str(people[0].id))
    harness = await records.create(owner, _SPEC, key="coder")
    verifier = DaimonJWTVerifier(secret=_SECRET, sessionmaker=sessions)

    async def harness_turn(account_id: uuid.UUID, thread: str) -> tuple[str, RelayTurn]:
        """One person's self-hosted turn: the credential the harness gets, as the relay reads it."""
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
                bind_session=True,
            )
        finally:
            current_execution_origin_id.reset(reset)
        bearer = minted.header.get_secret_value().removeprefix("Bearer ")
        access = await verifier.verify_token(bearer)
        turn = relay_turn(access.claims) if access is not None else None
        assert turn is not None and not turn.carded, "an uncarded harness credential"
        assert turn.token_jti == minted.jti
        return bearer, turn

    fernet = make_fernet()
    settings = SimpleNamespace(
        github_app=GithubAppSettings(app_id="1", private_key=SecretStr("unused"))
    )
    routers = TurnRouters(sessions, cast("Any", settings))
    (first_credential, first), (_, second) = [
        await harness_turn(person.id, f"thread-{n}") for n, person in enumerate(people)
    ]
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
