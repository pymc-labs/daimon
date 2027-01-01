"""Contained calls use the same live policy at every MCP entrance."""

from __future__ import annotations

import ast
import uuid
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from itertools import product
from pathlib import Path

import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from cryptography.fernet import Fernet
from daimon.adapters.mcp.auth.resolver import contained_identity_from_claims
from daimon.adapters.mcp.auth.verifier import CONTAINED_GRANT_KEY, DaimonJWTVerifier
from daimon.adapters.mcp.connector_relay import INTERACTIVE_LIMITS
from daimon.adapters.mcp.contained_access import (
    _live_skills,  # pyright: ignore[reportPrivateUsage]
    decide_contained,
    decision_claims,
)
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tools._live_asker import live_asker
from daimon.adapters.mcp.tools.connection_use import (
    copy_connection_skill,
    look,
    use_my_connections_impl,
)
from daimon.adapters.mcp.tools.skill_uploads import (
    _load_mcp_skill,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core._models import (
    AgentDaimonToolAllowlist,
    AgentToolRuleRecord,
    ChannelSkill,
    SelfHostedAgentRecord,
    TaskContinuation,
    TurnOrigin,
    Watch,
    WatchFiring,
)
from daimon.core.agent_record_facts import agent_facts
from daimon.core.authz import build_agent_ref
from daimon.core.billing import BillingConfig
from daimon.core.channel_skills import turn_channel_skills
from daimon.core.config import (
    CryptoSettings,
    GithubAppSettings,
    McpIdentitySettings,
    McpSettings,
)
from daimon.core.connections.deps import build as build_connection_deps
from daimon.core.connector_relay import relay_url
from daimon.core.contained_run import (
    _KINDS,  # pyright: ignore[reportPrivateUsage]
    AgentIdentity,
    ContainedGrant,
    ContainedRun,
    KeptElsewhere,
    definition_now,
)
from daimon.core.defaults.metadata import MA_METADATA_KEY_ISOLATED
from daimon.core.lead_intake_execution import (
    current_intake_execution,
    current_routine_start_private,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import bind_execution_session, mint_agent_mcp_token
from daimon.core.mcp_identity import encode_seed, generate_signing_key, identity_signer
from daimon.core.mcp_identity import relay_url as signed_relay_url
from daimon.core.mcp_tool_call import McpToolSession, mcp_tool_session
from daimon.core.routine_approval import revision_now
from daimon.core.scope import DeploymentDefault
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores.accounts import set_role
from daimon.core.stores.channel_skills import add_channel_skill
from daimon.core.stores.connections import (
    ToolNote,
    add_share,
    create_connection,
    note_tools,
    set_level,
)
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.routines import get_routine
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import create_origin
from daimon.core.stores.watches import set_watch_control
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall, ToolSafetyPolicy
from daimon.core.turn_origin import execution_origin
from daimon.testing.asgi import mcp_session
from daimon.testing.builders import new_routine, new_routine_execution, set_routine_private
from daimon.testing.connection_server import ConnectionServer, public_address, tool
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma import no_agents
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_helpers import door_settings
from daimon.testing.watch_fixtures import install_poll_ports
from fastmcp.exceptions import ToolError
from mux.contracts.ids import ModelRef, Scope, SkillRef
from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from pydantic import HttpUrl, SecretStr
from sqlalchemy import delete, event, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.types import ASGIApp

_SECRET = b"c" * 32
ALLOWED: Mapping[str, object] = {
    "enabled": True,
    "permission_policy": {"type": "always_allow"},
}
_MCP = Path(__file__).parents[2] / "adapters/mcp/daimon/adapters/mcp"


def provider_agent(
    agent_id: str,
    tenant_id: uuid.UUID,
    *,
    name: str = "bound",
    url: str | None = "https://records.example.test/mcp",
    default: Mapping[str, object] = ALLOWED,
    skills: tuple[str, ...] = (),
    metadata: Mapping[str, str] | None = None,
    archived: bool = False,
) -> BetaManagedAgentsAgent:
    """An agent the first provider keeps, with one connector and custom skills pinned at v1."""
    return ma_agent(
        id=agent_id,
        name=name,
        tenant_id=tenant_id,
        metadata=metadata,
        mcp_servers=[] if url is None else [{"type": "url", "name": "records", "url": url}],
        tools=[]
        if url is None
        else [
            {
                "type": "mcp_toolset",
                "mcp_server_name": "records",
                "default_config": default,
                "configs": [],
            }
        ],
        skills=[{"type": "custom", "skill_id": skill, "version": "v1"} for skill in skills],
        archived_at=datetime.now(UTC) if archived else None,
    )


async def save_local_agent(
    session: AsyncSession, tenant_id: uuid.UUID, agent_id: str, spec: AgentSpec
) -> None:
    """Keep `spec` as Daimon's own record of the agent, in place of an older one."""
    now = datetime.now(UTC)
    await session.merge(
        SelfHostedAgentRecord(
            id=agent_id,
            tenant_id=tenant_id,
            name=spec.name,
            spec=spec.model_dump(mode="json"),
            skill_attachments=[],
            revision=1,
            created_at=now,
            updated_at=now,
            archived_at=None,
        )
    )


class LiveProvider:
    """The first provider: it answers with `agent` as that stands at each read, and counts.
    With `agent` None it is down. `others` are listed beside it."""

    def __init__(self, agent: BetaManagedAgentsAgent) -> None:
        self.agent: BetaManagedAgentsAgent | None = agent
        self.others: list[BetaManagedAgentsAgent] = []
        self.reads: list[str] = []
        self.router = router = MARouter()
        router.add("GET", rf"/v1/agents/{agent.id}", lambda r, _m: self._answer(r, one=True))
        router.add("GET", r"/v1/agents", lambda r, _m: self._answer(r, one=False))
        self.client = build_fake_anthropic(router.dispatch)

    def _answer(self, request: httpx.Request, *, one: bool) -> httpx.Response:
        self.reads.append("retrieve" if one else "list")
        if self.agent is None:
            return httpx.Response(400, json={"type": "error", "error": {"type": "api_error"}})
        if one:
            return httpx.Response(200, json=self.agent.model_dump(mode="json"))
        # As the provider lists by default: no archived agent.
        listed = [each for each in (self.agent, *self.others) if each.archived_at is None]
        return httpx.Response(200, json={"data": [each.model_dump(mode="json") for each in listed]})


def _bearer_routes() -> tuple[str, ...]:
    tree = ast.parse((_MCP / "server.py").read_text())
    declared = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not node.args:
            continue
        if (
            isinstance(node.func, ast.Attribute)
            and node.func.attr == "add_route"
            or isinstance(node.func, ast.Name)
            and node.func.id == "Route"
        ):
            path = node.args[0]
            declared.add(path.value if isinstance(path, ast.Constant) else ast.unparse(path))
    nonbearer = {
        "/web/daimon-face.png",
        "/uploads/{token}",
        "/helper-files/{token}/{name}",
        "/skill-files/{token}",
        "/coding-keys/claim",
        "/healthz",
        "/readyz",
        "/avatars/{token}/{sha12}.png",
        "/webhooks/stripe",
        "/billing/success",
        "/billing/cancel",
        "/oauth/slack/install",
        "/oauth/slack/callback",
        "/oauth/slack/connect",
        "/oauth/mcp/start",
        "/oauth/mcp/callback",
        "/oauth/microsoft/start",
        "/oauth/microsoft/callback",
        "/oauth/github/connect/{token}",
        "/oauth/github/callback",
        "/oauth/github/setup",
        "/oauth/github/confirm",
        "/oauth/github/link/platform-callback",
        "/oauth/github/link/{token}",
        "/webhooks/github",
        "/slack/file/{token}",
    }
    return tuple(sorted({"/mcp", *(declared - nonbearer)}))


_ROUTES = _bearer_routes()
_EXERCISED = {
    "/mcp",
    "/bundles",
    "RELAY_ROUTE",
    "RELAY_ROUTE + '/'",
    "prefix + CONNECTOR_ROUTE",
    "EVAL_MCP_ROUTE",
    "/billing/checkout",
    "GITHUB_ROUTER_ROUTE",
}


def _entrance_rows() -> list[object]:
    rows: list[object] = []
    for route, kind, admin in product(_ROUTES, (*_KINDS, "future_step"), (False, True)):
        rows.append(
            pytest.param(
                route,
                kind,
                admin,
                id=f"{route}-{kind}-{'admin' if admin else 'owner'}"
                # These two answer 503 before they look at a credential. The signed receiver
                # itself meets every kind in `test_door_relay.py`.
                + ("-only_route_registration" if route.startswith("RELAY_ROUTE") else ""),
            )
        )
    return rows


def _session_snapshot(
    agent_id: str, session_id: str, loadable: tuple[tuple[str, str], ...] = ()
) -> SessionSnapshot:
    return SessionSnapshot(
        ma_agent_id=agent_id,
        model_id="claude-sonnet-5",
        system_sha256="sys",
        skills_sha256="skills",
        environment_id="env",
        repo_url=None,
        repo_branch=None,
        memory_store_id="memory",
        vault_id="vault",
        tools_sha256="tools",
        mcp_servers_sha256="mcp",
        env_sha256="env",
        env_file_id="file",
        env_resource_id="resource",
        agent_version=1,
        agent_name="bound",
        chat_session_id=session_id,
        loadable_skills=loadable,
    )


async def _watch_run(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    platform: str,
    now: datetime,
    delivery: str,
    agent_id: str = "dm_agent_bound",
    loadable: tuple[tuple[str, str], ...] = (),
    name: str = "bound",
) -> tuple[uuid.UUID, str, uuid.UUID]:
    await install_poll_ports(session)
    await set_watch_control(session, scope="global", enabled=True)
    key, origin_id = uuid.uuid4(), uuid.uuid4()
    parent = "dm:source" if delivery == "dm" else "4241"
    made_in = "dm:source" if delivery == "dm" else "4242"
    scope = f"dm:{key}" if delivery == "dm" else "9001" if delivery == "new_thread" else made_in
    session_id, native_session_id = str(origin_id), f"native-{origin_id}"
    watch = Watch(
        tenant_id=tenant_id,
        owner_account_id=account_id,
        owner_external_id="42",
        platform=platform,
        parent_channel_id=parent,
        thread_id=made_in,
        agent_id=agent_id,
        agent_name=name,
        session_id=native_session_id if delivery == "thread" else None,
        delivery=delivery,
        instructions="Report changes.",
        producer=f"poll:{uuid.uuid4()}",
        page_id=uuid.uuid4(),
        source="poll",
        source_state={"tool": "read_thread", "arguments": {"thread_id": "other"}},
        rule={"projection": ".rows", "kind": "change"},
        expires_at=now + timedelta(minutes=5),
    )
    session.add(watch)
    await session.flush()
    wake = TaskContinuation(
        tenant_id=tenant_id,
        attended=False,
        platform=platform,
        parent_channel_id=parent,
        thread_id=scope if delivery == "new_thread" else made_in,
        requester_account_id=account_id,
        requester_external_user_id="42",
        target_ma_agent_id=agent_id,
        target_name=name,
        requested_work=None,
        reason="watch_fired" if delivery == "thread" else "watch_report",
        idempotency_key=key,
    )
    session.add(wake)
    await session.flush()
    session.add(
        WatchFiring(
            wake_key=key,
            watch_id=watch.id,
            revision=1,
            generation=0,
            events=[],
            omitted=0,
            delivery_thread_id=scope if delivery == "new_thread" else None,
            delivery_session_id=native_session_id if delivery == "dm" else None,
        )
    )
    await create_thread_session(
        session,
        tenant_id=tenant_id,
        platform=platform,
        thread_id=scope,
        account_id=account_id,
        ma_session_id=native_session_id,
        ma_agent_id=agent_id,
        channel_id=scope if delivery == "dm" else parent,
        effective_config=_session_snapshot(agent_id, session_id, loadable),
    )
    await create_origin(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        platform=platform,
        parent_channel_id=scope if delivery == "dm" else parent,
        thread_id=scope,
        responder_ma_agent_id=agent_id,
        responder_name=name,
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        expires_at=now + timedelta(minutes=5),
        now=now,
        sender_foreign=False,
        shared_channel=False,
        attended=False,
        origin_id=origin_id,
    )
    await session.flush()
    return wake.id, scope, origin_id


@pytest.mark.parametrize("route,kind,admin", _entrance_rows())
async def test_real_contained_credential_at_each_bearer_route(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    route: str,
    kind: str,
    admin: bool,
) -> None:
    assert route in _EXERCISED, f"classify the new bearer route {route}"
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    settings = door_settings("records").model_copy(
        update={
            "mcp": McpSettings(
                jwt_secret=SecretStr(_SECRET.decode()), public_url=HttpUrl("https://x/mcp")
            ),
            "tool_safety": ToolSafetyPolicy(enabled=True, agent_rules=True),
            "crypto": CryptoSettings(keys=(SecretStr(Fernet.generate_key().decode()),)),
            "github_app": GithubAppSettings(
                app_id="123456", private_key=SecretStr("stub-pem-not-parsed")
            ),
        }
    )
    settings = settings.model_copy(
        update={
            "mcp_identity": McpIdentitySettings.model_validate(
                {
                    "signing_key": encode_seed(generate_signing_key()),
                    "servers": [
                        *(
                            server.model_dump(mode="json")
                            for server in settings.mcp_identity.doors
                            if route != "prefix + CONNECTOR_ROUTE"
                        ),
                        {
                            "name": "aux",
                            "url": "https://aux.example.test/mcp",
                            "issuer": "synthetic",
                            "audience": "aux",
                        },
                    ],
                }
            )
        }
    )
    now = datetime.now(UTC)
    origin_id = None
    connection_id = None
    spec = None
    delivery = None
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=tenant.platform, external_id="42", tenant=tenant, account=account
        )
        if admin:
            await set_role(session, account.id, Role.ADMIN)
        agent_id = "agent_one" if kind == "private_job" else "dm_agent_bound"
        if kind == "private_job":
            routine = await new_routine(
                session, tenant, agent_id=agent_id, created_by_user_id="42", destination_kind="dm"
            )
            await set_routine_private(session, routine.id)
            live = await get_routine(session, routine.id, tenant_id=tenant.id)
            assert live is not None
            run_id = await new_routine_execution(
                session,
                tenant_id=tenant.id,
                routine_id=routine.id,
                revision=await revision_now(session, live),
                expires_at=now + timedelta(minutes=5),
            )
            routine_fire = (routine.id, run_id)
            channel = "dm:contained-run"
            source_url = "https://records.example.test/mcp"
            source = AgentSpec(
                name="bound",
                model=ModelRef(provider="anthropic", id="claude-sonnet-4-5"),
                tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
                mcp_servers=(MCPConnection(name="records", url=source_url),),
            )
            own_url = str(settings.mcp.public_url)
            relayed = str(relay_url(own_url, "records"))
            grant = ContainedRun(
                kind,
                frozenset({"now", "what_can_i_use"}),
                frozenset(),
                (),
                (("records", relayed),),
                (("records", frozenset({"get_summary"})),),
                agent_id=agent_id,
                own_url=own_url,
                definition_urls=(("records", source_url),),
            ).granted(
                source.model_copy(
                    update={
                        "mcp_servers": (
                            MCPConnection(
                                name=DAIMON_SERVER_NAME,
                                url=own_url,
                                tool_policy={"allowed_tools": ["now", "what_can_i_use"]},
                            ),
                            MCPConnection(
                                name="records",
                                url=relayed,
                                tool_policy={"allowed_tools": ["get_summary"]},
                            ),
                        )
                    }
                )
            )
        else:
            routine_fire = None
            delivery = ("dm", "new_thread", "thread")[_ROUTES.index(route) % 3]
            run_id, channel, origin_id = await _watch_run(
                session, tenant.id, account.id, tenant.platform, now, delivery
            )
            source_url = "https://records.example.test/mcp"
            spec = AgentSpec(
                name="bound",
                model=ModelRef(
                    provider="openai" if route == "prefix + CONNECTOR_ROUTE" else "selfhosted",
                    id="model",
                ),
                tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
                mcp_servers=(MCPConnection(name="records", url=source_url),),
            )
            session.add(
                SelfHostedAgentRecord(
                    id=agent_id,
                    tenant_id=tenant.id,
                    name=spec.name,
                    spec=spec.model_dump(mode="json"),
                    skill_attachments=[],
                    revision=1,
                    created_at=now,
                    updated_at=now,
                    archived_at=None,
                )
            )
            connection = await create_connection(
                session,
                tenant_id=tenant.id,
                key="records",
                name="Records",
                url=source_url,
                sign_in="none",
                signed_server=None,
                added_by=account.id,
                preapproved=True,
            )
            connection_id = connection.id
            await note_tools(
                session,
                tenant_id=tenant.id,
                connection_id=connection.id,
                listed=[ToolNote("get_summary", "read", {})],
            )
            relayed = str(relay_url(str(settings.mcp.public_url), "records"))
            grant = ContainedRun(
                kind,
                frozenset({"now"}) if kind == "future_step" else frozenset(),
                frozenset(),
                (),
                (("records", relayed),),
                (("records", frozenset({"get_summary"})),),
                agent_id,
                str(settings.mcp.public_url),
                (("records", source_url),),
                connection_servers=("records",)
                if route in {"/billing/checkout", "prefix + CONNECTOR_ROUTE"} and not admin
                else (),
            ).granted(
                spec.model_copy(
                    update={
                        "mcp_servers": (
                            MCPConnection(
                                name="records",
                                url=relayed,
                                tool_policy={"allowed_tools": ["get_summary"]},
                            ),
                            *(
                                (
                                    MCPConnection(
                                        name=DAIMON_SERVER_NAME,
                                        url=str(settings.mcp.public_url),
                                        tool_policy={"allowed_tools": ["now"]},
                                    ),
                                )
                                if kind == "future_step"
                                else ()
                            ),
                        ),
                    }
                )
            )
        derived = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id)
        kept = provider_agent(agent_id, tenant.id) if kind == "private_job" else None

        def provider_client() -> AsyncAnthropic:
            return no_agents() if kept is None else LiveProvider(kept).client

        fire_context = current_intake_execution.set(routine_fire)
        private_context = current_routine_start_private.set(True if routine_fire else None)
        try:
            token = await mint_agent_mcp_token(
                session,
                account_id=account.id,
                tenant_id=tenant.id,
                agent_id=derived,
                label="turn",
                secret=_SECRET,
                now=now,
                ttl_days=120 / 86400,
                chat_execution=True,
                surface="provider_turn",
                platform=tenant.platform,
                channel_id=channel,
                contained_grant=grant,
                contained_id=run_id,
                routine_fire=routine_fire,
            )
            ordinary_token = await mint_agent_mcp_token(
                session,
                account_id=account.id,
                tenant_id=tenant.id,
                agent_id=derived,
                label="turn",
                secret=_SECRET,
                now=now,
                ttl_days=120 / 86400,
                chat_execution=True,
                surface="provider_turn",
                platform=tenant.platform,
                channel_id=channel,
                routine_fire=routine_fire,
            )
        finally:
            current_routine_start_private.reset(private_context)
            current_intake_execution.reset(fire_context)
    if origin_id is not None:
        with execution_origin(origin_id):
            token = await bind_execution_session(
                db_session_factory,
                token=token,
                secret=_SECRET,
                scope=Scope(
                    tenant_id=str(tenant.id),
                    account_id=str(account.id),
                    principal_id="turn",
                    authorization_id="turn",
                ),
                agent_id=derived,
                now=now,
            )
            ordinary_token = await bind_execution_session(
                db_session_factory,
                token=ordinary_token,
                secret=_SECRET,
                scope=Scope(
                    tenant_id=str(tenant.id),
                    account_id=str(account.id),
                    principal_id="turn",
                    authorization_id="turn",
                ),
                agent_id=derived,
                now=now,
            )
    access = await DaimonJWTVerifier(secret=_SECRET, sessionmaker=db_session_factory).verify_token(
        token
    )
    assert access is not None, "the owner's contained place must not get admin_required"
    verified = access.claims[CONTAINED_GRANT_KEY]
    assert isinstance(verified, ContainedGrant)
    assert verified.binding is not None and verified.binding.platform == tenant.platform
    assert verified.binding.channel_id == channel
    nested_identity = contained_identity_from_claims(access.claims, verified)
    assert nested_identity is not None
    assert nested_identity.contained_grant is verified
    asking = await live_asker(
        McpRuntime(db_session_factory, provider_client(), settings, DeploymentDefault()),
        nested_identity,
    )
    assert asking is not None and asking.turn.agent_id == agent_id
    direct_decision = await decide_contained(
        McpRuntime(db_session_factory, provider_client(), settings, DeploymentDefault()),
        nested_identity,
    )
    assert direct_decision is not None and direct_decision.own_tools.get(
        DAIMON_SERVER_NAME, frozenset()
    ) == (frozenset({"now", "what_can_i_use"}) if kind == "private_job" else frozenset())
    nested_decision = await decision_claims(
        McpRuntime(db_session_factory, provider_client(), settings, DeploymentDefault()),
        access.claims,
    )
    assert nested_decision is not None and nested_decision == direct_decision
    if route == "/mcp":
        runtime = McpRuntime(db_session_factory, provider_client(), settings, DeploymentDefault())
        with pytest.raises(ToolError):
            await copy_connection_skill(
                runtime, nested_identity, agent_id=agent_id, connection="records", skill="guide"
            )
        with pytest.raises(ToolError):
            await use_my_connections_impl(runtime, nested_identity, connection="records")
        if kind == "watch_report":
            # A list ends with what else the person has. None of it is the run's.
            async with db_session_factory.begin() as session:
                waiting = await create_connection(
                    session,
                    tenant_id=tenant.id,
                    key="waiting",
                    name="Waiting",
                    url="https://waiting.example.test/mcp",
                    sign_in="none",
                    signed_server=None,
                    added_by=None,
                    preapproved=False,
                )
                await add_share(
                    session,
                    tenant_id=tenant.id,
                    connection_id=waiting.id,
                    audience="person",
                    person_id=account.id,
                    requested_by=None,
                )
            told = McpRuntime(
                db_session_factory,
                no_agents(),
                settings,
                DeploymentDefault(),
                connections=build_connection_deps(
                    sessions=db_session_factory,
                    client=no_agents(),
                    fernet=None,
                    settings=settings,
                ),
            )
            ordinary = replace(nested_identity, contained_claim=None, contained_grant=None)
            assert "waiting" in " ".join((await look(told, ordinary)).notes)
            ended = await look(told, nested_identity)
            assert (ended.sources, ended.notes) == ([], ())
        requested: list[str] = []

        async def reject_network(
            _transport: httpx.AsyncHTTPTransport, request: httpx.Request
        ) -> httpx.Response:
            requested.append(str(request.url))
            return httpx.Response(404)

        ungranted = ma_agent(
            id=agent_id,
            mcp_servers=[
                {
                    "type": "url",
                    "name": "ungranted",
                    "url": signed_relay_url(str(settings.mcp.public_url), "aux"),
                }
            ],
        )
        skill_runtime = McpRuntime(
            db_session_factory,
            provider_client(),
            settings,
            DeploymentDefault(),
            identity_signer=identity_signer(settings.mcp_identity),
        )
        with monkeypatch.context() as network:
            network.setattr(httpx.AsyncHTTPTransport, "handle_async_request", reject_network)
            try:
                with pytest.raises(ToolError, match="This routine run is no longer available"):
                    await _load_mcp_skill(
                        skill_runtime,
                        nested_identity,
                        None,
                        agent=ungranted,
                        agent_name="bound",
                        server="ungranted",
                        skill="guide",
                    )
            finally:
                assert requested == []
    if kind == "watch_report":
        assert tuple(target.tools for target in direct_decision.declared) == (
            frozenset({"get_summary"}),
        )
        if route == "/billing/checkout" and not admin:
            assert spec is not None
            async with db_session_factory.begin() as session:
                local = await session.get(SelfHostedAgentRecord, agent_id)
                assert local is not None
                local.spec = {**local.spec, "mcp_servers": [], "tools": []}
            connection_only = await decide_contained(
                McpRuntime(
                    db_session_factory,
                    provider_client(),
                    settings,
                    DeploymentDefault(),
                    connections=build_connection_deps(
                        sessions=db_session_factory,
                        client=provider_client(),
                        fernet=None,
                        settings=settings,
                    ),
                ),
                nested_identity,
            )
            assert connection_only is not None
            # A watch is not given `use_tool`, the only way to a workspace connection.
            assert verified.connection_servers == ()
            assert connection_only.declared == connection_only.connections == ()
            async with db_session_factory.begin() as session:
                local = await session.get(SelfHostedAgentRecord, agent_id)
                assert local is not None
                local.spec = spec.model_dump(mode="json")
    upstream = ConnectionServer(tools=[tool("get_summary", reads=True), tool("other", reads=True)])
    upstream_requests: list[httpx.Request] = []

    def answer_upstream(request: httpx.Request) -> httpx.Response:
        upstream_requests.append(request)
        return upstream(request)

    @asynccontextmanager
    async def open_connection(url: str, bearer: str | None) -> AsyncIterator[McpToolSession]:
        async with mcp_tool_session(
            url,
            bearer,
            resolve=public_address,
            transport=httpx.MockTransport(answer_upstream),
            limits=INTERACTIVE_LIMITS,
        ) as opened:
            yield opened

    def mounted_app() -> ASGIApp:
        return create_mcp_app(
            settings=settings,
            sessionmaker=db_session_factory,
            anthropic=provider_client(),
            connector_open_session=open_connection,
            billing_config=BillingConfig(
                secret_key=SecretStr("synthetic"),
                webhook_secret=SecretStr("synthetic"),
                prices={10: "synthetic-price"},
                success_url="https://x/success",
                cancel_url="https://x/cancel",
            ),
        )

    app = mounted_app()
    listing = await mcp_session(app, token=token, method="tools/list")
    names = {item["name"] for item in listing["result"]["tools"]}
    if admin and kind != "future_step":
        ordinary_listing = await mcp_session(app, token=ordinary_token, method="tools/list")
        ordinary_names = {item["name"] for item in ordinary_listing["result"]["tools"]}
        assert names == ordinary_names & set(grant.daimon_tools)
    assert names == ({"now", "what_can_i_use"} if kind == "private_job" else set())
    if route == "/mcp":
        result = await mcp_session(
            app, token=token, method="tools/call", params={"name": "now", "arguments": {}}
        )
        assert result["result"]["isError"] is (kind != "private_job")
        if kind == "private_job":
            available = await mcp_session(
                app,
                token=token,
                method="tools/call",
                params={"name": "what_can_i_use", "arguments": {}},
            )
            assert available["result"]["isError"] is False
        outside = await mcp_session(
            app, token=token, method="tools/call", params={"name": "list_routines", "arguments": {}}
        )
        assert outside["result"]["isError"] is True
        before = len(upstream_requests)
        excluded = (
            ("find_tools", {"query": "records"}),
            ("use_tool", {"connection": "records", "tool": "get_summary", "arguments": {}}),
            ("list_loadable_skills", {}),
            ("load_skill", {"name": "ungranted"}),
        )
        if kind != "private_job":  # Offered none of Daimon's tools, it can call none.
            from .test_contained_own_tools import CALLS

            assert len(CALLS) == 22
            excluded += tuple((name, arguments) for name, (arguments, _) in CALLS.items())
        for name, arguments in excluded:
            refused = await mcp_session(
                app, token=token, method="tools/call", params={"name": name, "arguments": arguments}
            )
            assert refused["result"]["isError"] is True, name
            assert "ungranted" not in str(refused), name
            assert len(upstream_requests) == before, name
        if kind == "private_job":
            async with db_session_factory.begin() as session:
                session.add(
                    AgentToolRuleRecord(
                        tenant_id=tenant.id,
                        agent_id=agent_id,
                        agent_name="bound",
                        tool_key=f"{DAIMON_SERVER_NAME}/now",
                        server_url=str(settings.mcp.public_url),
                        channel_id=None,
                        rule="deny",
                        scope="chat_and_routines",
                        revision=1,
                        set_by="admin",
                        set_at=now,
                    )
                )
            ruled_out = await mcp_session(
                app, token=token, method="tools/call", params={"name": "now", "arguments": {}}
            )
            assert ruled_out["result"]["isError"] is True
            async with db_session_factory.begin() as session:
                await session.execute(
                    delete(AgentToolRuleRecord).where(
                        AgentToolRuleRecord.tenant_id == tenant.id,
                        AgentToolRuleRecord.agent_id == agent_id,
                    )
                )
            async with db_session_factory.begin() as session:
                session.add(
                    AgentDaimonToolAllowlist(tenant_id=tenant.id, agent_id=derived, tool_names=[])
                )
            narrowed = await mcp_session(
                app, token=token, method="tools/call", params={"name": "now", "arguments": {}}
            )
            assert narrowed["result"]["isError"] is True
        return
    path, method, status = {
        "/bundles": ("/bundles", "PUT", 403),
        "/billing/checkout": ("/billing/checkout", "POST", 403),
        "GITHUB_ROUTER_ROUTE": ("/github/mcp", "POST", 401),
        "EVAL_MCP_ROUTE": (f"/eval-mcp/{uuid.uuid4()}/records", "GET", 401),
        "RELAY_ROUTE": ("/mcp-identity/records", "GET", 503),
        "RELAY_ROUTE + '/'": ("/mcp-identity/records/", "GET", 503),
        "prefix + CONNECTOR_ROUTE": ("/mcp/connectors/records", "POST", 200),
    }[route]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://x"
    ) as http:
        if route == "prefix + CONNECTOR_ROUTE" and kind == "watch_report" and admin:
            assert spec is not None
            previous = "https://previous.example.test/mcp"
            async with db_session_factory.begin() as session:
                local = await session.get(SelfHostedAgentRecord, agent_id)
                assert local is not None
                local.spec = spec.model_copy(
                    update={"mcp_servers": (MCPConnection(name="records", url=previous),)}
                ).model_dump(mode="json")
            warm = await http.post(
                path,
                headers={"Authorization": f"Bearer {ordinary_token}"},
                json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
            )
            assert warm.status_code == 200 and warm.json()["result"]["tools"]
            assert {request.headers["host"] for request in upstream_requests} == {
                "previous.example.test"
            }
            async with db_session_factory.begin() as session:
                local = await session.get(SelfHostedAgentRecord, agent_id)
                assert local is not None
                local.spec = spec.model_dump(mode="json")
            upstream_requests.clear()
            # The relay still holds the previous address for this turn. An ordinary call goes
            # there; a contained one reaches neither address until both reads agree.
            stale = await http.post(
                path,
                headers={"Authorization": f"Bearer {token}"},
                json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
            )
            assert stale.status_code == 200 and stale.json()["result"]["tools"] == []
            assert upstream_requests == []
            app = mounted_app()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://x"
    ) as http:
        response = await http.request(
            method,
            path,
            headers={"Authorization": f"Bearer {token}"},
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
            if route == "prefix + CONNECTOR_ROUTE"
            else None,
        )
    assert response.status_code == status, (route, kind, admin, response.text)
    if route == "RELAY_ROUTE":
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://x"
        ) as client:
            signed = await client.post(
                "/mcp-identity/aux",
                headers={"Authorization": f"Bearer {token}"},
                json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
            )
        assert signed.status_code == 403
    if route == "prefix + CONNECTOR_ROUTE":
        assert not any(
            request.headers["host"] == "previous.example.test" for request in upstream_requests
        )
        assert {item["name"] for item in response.json()["result"]["tools"]} == (
            {"get_summary"} if kind == "watch_report" else set()
        )
        if admin and kind != "future_step":
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="https://x"
            ) as client:
                ordinary = await client.post(
                    path,
                    headers={"Authorization": f"Bearer {ordinary_token}"},
                    json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                )
            assert ordinary.status_code == 200
            ordinary_names = {item["name"] for item in ordinary.json()["result"]["tools"]}
            assert {item["name"] for item in response.json()["result"]["tools"]} == (
                ordinary_names & set(dict(grant.connector_reads)["records"])
            )
        if not admin or kind != "watch_report":
            assert bool(upstream_requests) is (kind == "watch_report")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://x"
        ) as client:

            async def call(name: str) -> httpx.Response:
                return await client.post(
                    path,
                    headers={"Authorization": f"Bearer {token}"},
                    json={
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {"name": name, "arguments": {}},
                    },
                )

            before = len(upstream_requests)
            if kind == "watch_report":
                allowed = await call("get_summary")
                assert allowed.status_code == 200 and not allowed.json()["result"]["isError"]
                assert len(upstream_requests) > before
                assert {request.headers["host"] for request in upstream_requests[before:]} == {
                    "records.example.test"
                }
                before = len(upstream_requests)
                if not admin:
                    assert connection_id is not None
                    async with db_session_factory.begin() as session:
                        await note_tools(
                            session,
                            tenant_id=tenant.id,
                            connection_id=connection_id,
                            listed=[ToolNote("get_summary", "read", {})],
                        )
                        assert await set_level(
                            session,
                            tenant_id=tenant.id,
                            connection_id=connection_id,
                            name="get_summary",
                            level="none",
                        )
                    # The declared route does not ask the workspace connection.
                    disabled = await call("get_summary")
                    assert disabled.status_code == 200 and not disabled.json()["result"]["isError"]
                    assert len(upstream_requests) > before
                    before = len(upstream_requests)
                    async with db_session_factory.begin() as session:
                        assert await set_level(
                            session,
                            tenant_id=tenant.id,
                            connection_id=connection_id,
                            name="get_summary",
                            level="full",
                        )
                changed_settings = settings.model_copy(
                    update={
                        "tool_safety": ToolSafetyPolicy(
                            enabled=False, effects={"records/get_summary": "write"}
                        )
                    }
                )
                changed_app = create_mcp_app(
                    settings=changed_settings,
                    sessionmaker=db_session_factory,
                    anthropic=provider_client(),
                    connector_open_session=open_connection,
                )
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=changed_app), base_url="https://x"
                ) as changed_client:
                    write = await changed_client.post(
                        path,
                        headers={"Authorization": f"Bearer {token}"},
                        json={
                            "jsonrpc": "2.0",
                            "id": 3,
                            "method": "tools/call",
                            "params": {"name": "get_summary", "arguments": {}},
                        },
                    )
                assert write.status_code == 200 and "error" in write.json()
                assert len(upstream_requests) == before
                if delivery != "dm":
                    async with db_session_factory.begin() as session:
                        session.add(
                            AgentToolRuleRecord(
                                tenant_id=tenant.id,
                                agent_id=agent_id,
                                agent_name="bound",
                                tool_key="records/get_summary",
                                server_url=source_url,
                                channel_id="4241",
                                rule="deny",
                                scope="chat_and_routines",
                                revision=1,
                                set_by="admin",
                                set_at=now,
                            )
                        )
                    ruled_out = await call("get_summary")
                    assert ruled_out.status_code == 200 and "error" in ruled_out.json()
                    async with db_session_factory.begin() as session:
                        await session.execute(
                            delete(AgentToolRuleRecord).where(
                                AgentToolRuleRecord.tenant_id == tenant.id,
                                AgentToolRuleRecord.agent_id == agent_id,
                            )
                        )
                    before = len(upstream_requests)
                if not admin:
                    engine = db_session_factory.kw["bind"]

                    def unreadable(
                        _connection: object,
                        _cursor: object,
                        statement: str,
                        _parameters: object,
                        _context: object,
                        _executemany: bool,
                    ) -> None:
                        if "from watches" in statement.lower():
                            raise SQLAlchemyError("watch row unreadable")

                    event.listen(engine.sync_engine, "before_cursor_execute", unreadable)
                    try:
                        blocked = await call("get_summary")
                    finally:
                        event.remove(engine.sync_engine, "before_cursor_execute", unreadable)
                    assert blocked.status_code == 200 and "error" in blocked.json()
                    assert len(upstream_requests) == before

                    async def unreadable_live(*_args: object, **_kwargs: object) -> None:
                        raise SQLAlchemyError("live row unreadable")

                    # Every live read used by the shared decision refuses when its row fails.
                    for reader in (
                        "daimon.adapters.mcp.tools._live_asker.live_asker",
                        "daimon.adapters.mcp.contained_access.authority",
                        "daimon.adapters.mcp.contained_access.definition_now",
                        "daimon.adapters.mcp.contained_access._live_connections",
                        "daimon.adapters.mcp.contained_access._live_skills",
                        "daimon.adapters.mcp.contained_access._live_own",
                    ):
                        with monkeypatch.context() as patcher:
                            patcher.setattr(reader, unreadable_live)  # patch-ok: only raises
                            blocked = await call("get_summary")
                        assert blocked.status_code == 200 and "error" in blocked.json(), reader
                        assert len(upstream_requests) == before, reader
            outside = await call("other")
            assert outside.status_code == 200 and "error" in outside.json()
            assert len(upstream_requests) == before
            if kind == "future_step":
                refused = await call("get_summary")
                assert refused.status_code == 200 and "error" in refused.json()
                assert upstream_requests == []
            if kind == "watch_report":
                assert spec is not None
                async with db_session_factory.begin() as session:
                    local = await session.get(SelfHostedAgentRecord, agent_id)
                    assert local is not None
                    local.spec = {**local.spec, "mcp_servers": []}
                narrowed = await call("get_summary")
                assert narrowed.status_code == 200
                assert len(upstream_requests[before:]) == 0
                assert "error" in narrowed.json()
                async with db_session_factory.begin() as session:
                    local = await session.get(SelfHostedAgentRecord, agent_id)
                    assert local is not None
                    local.spec = spec.model_dump(mode="json")
                    assert origin_id is not None
                    origin = await session.get(TurnOrigin, origin_id)
                    assert origin is not None
                    origin.expires_at = now - timedelta(seconds=1)
                missing_origin = await call("get_summary")
                assert missing_origin.status_code == 200 and "error" in missing_origin.json()
                assert len(upstream_requests) == before


@pytest.mark.parametrize("record", [False, True], ids=["kept_elsewhere", "local_record"])
@pytest.mark.parametrize("agent_pin", [False, True], ids=["channel_pin", "agent_pin"])
async def test_live_skill_pin_still_limits_the_frozen_grant(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    record: bool,
    agent_pin: bool,
) -> None:
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    settings = door_settings("records").model_copy(
        update={
            "mcp": McpSettings(
                jwt_secret=SecretStr(_SECRET.decode()), public_url=HttpUrl("https://x/mcp")
            )
        }
    )
    now = datetime.now(UTC)
    agent_id = "dm_agent_pins" if record else "agent_pins"
    source_url = "https://records.example.test/mcp"
    spec = AgentSpec(
        name="bound",
        model=ModelRef(provider="selfhosted" if record else "anthropic", id="model"),
        tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
        mcp_servers=(MCPConnection(name="records", url=source_url),),
        skills=(SkillRef(id="guide", version="v1"),) if agent_pin else (),
    )
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=tenant.platform, external_id="42", tenant=tenant, account=account
        )
        run_id, channel, origin_id = await _watch_run(
            session,
            tenant.id,
            account.id,
            tenant.platform,
            now,
            "dm",
            agent_id,
            (("guide", "v1"), ("new", "v1")),
        )
        if record:
            session.add(
                SelfHostedAgentRecord(
                    id=agent_id,
                    tenant_id=tenant.id,
                    name=spec.name,
                    spec=spec.model_dump(mode="json"),
                    skill_attachments=[],
                    revision=1,
                    created_at=now,
                    updated_at=now,
                    archived_at=None,
                )
            )
        if not agent_pin:
            await add_channel_skill(
                session,
                tenant_id=tenant.id,
                platform=tenant.platform,
                channel_id=channel,
                skill_id="guide",
                version="v1",
                name="Guide",
                owner_agent_name="bound",
                actor_account_id=account.id,
            )
        relayed = str(relay_url(str(settings.mcp.public_url), "records"))
        grant = ContainedRun(
            "watch_report",
            frozenset(),
            frozenset(),
            (("guide", "v1"),),
            (("records", relayed),),
            (("records", frozenset({"get_summary"})),),
            agent_id,
            str(settings.mcp.public_url),
            definition_urls=(("records", source_url),),
            agent_name="bound",
        ).granted(
            spec.model_copy(
                update={
                    "skills": (SkillRef(id="guide", version="v1"),),
                    "mcp_servers": (
                        MCPConnection(
                            name="records",
                            url=relayed,
                            tool_policy={"allowed_tools": ["get_summary"]},
                        ),
                    ),
                }
            )
        )
        token = await mint_agent_mcp_token(
            session,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id),
            label="turn",
            secret=_SECRET,
            now=now,
            ttl_days=120 / 86400,
            chat_execution=True,
            surface="provider_turn",
            platform=tenant.platform,
            channel_id=channel,
            contained_grant=grant,
            contained_id=run_id,
        )
    with execution_origin(origin_id):
        token = await bind_execution_session(
            db_session_factory,
            token=token,
            secret=_SECRET,
            scope=Scope(
                tenant_id=str(tenant.id),
                account_id=str(account.id),
                principal_id="turn",
                authorization_id="turn",
            ),
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id),
            now=now,
        )
    access = await DaimonJWTVerifier(secret=_SECRET, sessionmaker=db_session_factory).verify_token(
        token
    )
    assert access is not None
    verified = access.claims[CONTAINED_GRANT_KEY]
    assert isinstance(verified, ContainedGrant)
    identity = contained_identity_from_claims(access.claims, verified)
    assert identity is not None
    live = LiveProvider(provider_agent(agent_id, tenant.id, skills=("guide",) if agent_pin else ()))
    runtime = McpRuntime(
        db_session_factory, no_agents() if record else live.client, settings, DeploymentDefault()
    )

    async def pins() -> frozenset[tuple[str, str]]:
        """The pins still held, for a run that may call `load_skill`. A watch may not, so its
        own decision offers none."""
        decision = await decide_contained(runtime, identity)
        assert decision is not None and decision.skills == frozenset()
        agent = decision.agent
        if agent is None:
            kept = await definition_now(db_session_factory, AgentIdentity(tenant.id, agent_id))
            assert not isinstance(kept, KeptElsewhere) and kept is not None
            agent = agent_facts(kept, tenant_id=str(tenant.id))
        asking = await live_asker(runtime, identity)
        assert asking is not None

        async def load_skill(call: ToolCall) -> bool:
            return call.tool_name == "load_skill"

        return await _live_skills(runtime, identity, asking, verified, agent, load_skill)

    before = await decide_contained(runtime, identity)
    assert before is not None
    assert tuple(target.tools for target in before.declared) == (frozenset({"get_summary"}),)
    # Each decision reads the agent from its provider once, and never from a cache.
    assert live.reads == ([] if record else ["retrieve"])  # `records` is a data server.
    assert await pins() == frozenset({("guide", "v1")})
    if not record:
        kept = live.agent
        for broken in (None, provider_agent(agent_id, tenant.id, archived=True)):
            live.agent = broken
            closed = await decide_contained(runtime, identity)
            assert closed is not None and closed.grant is None
            assert (closed.declared, closed.skills) == ((), frozenset())
        live.agent = kept
        if not agent_pin:
            # A channel keeps a skill under any name of its agent: the one it is found by, here
            # "bound", or its definition's. A new turn is prepared with it under the same names.
            live.agent = named = provider_agent(agent_id, tenant.id).model_copy(
                update={"name": "analyst"}
            )
            pin = {"tenant_id": tenant.id, "platform": tenant.platform, "channel_id": channel}
            for owner, held in (("bound", ["guide"]), ("analyst", ["guide"]), ("another", [])):
                async with db_session_factory.begin() as session:
                    await session.execute(
                        update(ChannelSkill).filter_by(**pin).values(owner_agent_name=owner)
                    )
                prepared = await turn_channel_skills(
                    db_session_factory,
                    no_agents(),
                    agent=named,
                    agent_names=build_agent_ref(named.name, named.metadata, "bound").names,
                    **pin,
                )
                assert [skill.skill_id for skill in prepared.kept] == held, owner
                assert [skill for skill, _ in await pins()] == held, owner
            async with db_session_factory.begin() as session:
                await session.execute(
                    update(ChannelSkill).filter_by(**pin).values(owner_agent_name="bound")
                )
    if agent_pin:
        async with db_session_factory.begin() as session:
            if record:
                local = await session.get(SelfHostedAgentRecord, agent_id)
                assert local is not None
                local.spec = {**local.spec, "metadata": {MA_METADATA_KEY_ISOLATED: "true"}}
            else:
                live.agent = provider_agent(
                    agent_id,
                    tenant.id,
                    skills=("guide",),
                    metadata={MA_METADATA_KEY_ISOLATED: "true"},
                )
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="connections",
                value="off",
                set_by=None,
                surface="cli",
            )
        isolated = await decide_contained(runtime, identity)
        assert isolated is not None and isolated.declared == ()
        async with db_session_factory.begin() as session:
            for target, key in (
                (FeatureTarget("workspace"), "connections"),
                (FeatureTarget("agent", agent_id=agent_id), "agent_connections"),
            ):
                await set_feature_value(
                    session,
                    tenant_id=tenant.id,
                    target=target,
                    key=key,
                    value="on",
                    set_by=None,
                    surface="cli",
                )
        reopened = await decide_contained(runtime, identity)
        assert reopened is not None and tuple(target.tools for target in reopened.declared) == (
            frozenset({"get_summary"}),
        )
    async with db_session_factory.begin() as session:
        if agent_pin and record:
            local = await session.get(SelfHostedAgentRecord, agent_id)
            assert local is not None
            local.spec = {**local.spec, "skills": []}
        elif agent_pin:
            live.agent = provider_agent(agent_id, tenant.id)
        elif not agent_pin:
            await session.execute(
                delete(ChannelSkill).where(
                    ChannelSkill.tenant_id == tenant.id,
                    ChannelSkill.platform == tenant.platform,
                    ChannelSkill.channel_id == channel,
                    ChannelSkill.skill_id == "guide",
                )
            )
            await add_channel_skill(
                session,
                tenant_id=tenant.id,
                platform=tenant.platform,
                channel_id=channel,
                skill_id="guide",
                version="v1",
                name="Guide",
                owner_agent_name="another-agent",
                actor_account_id=account.id,
            )
            await add_channel_skill(
                session,
                tenant_id=tenant.id,
                platform=tenant.platform,
                channel_id=channel,
                skill_id="new",
                version="v1",
                name="New",
                owner_agent_name="bound",
                actor_account_id=account.id,
            )
    assert await pins() == frozenset()


async def test_local_private_isolation_follows_the_connections_switch_and_offers_no_memory(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = door_settings("records").model_copy(
        update={
            "mcp": McpSettings(
                jwt_secret=SecretStr(_SECRET.decode()), public_url=HttpUrl("https://x/mcp")
            )
        }
    )
    now = datetime.now(UTC)
    agent_id = "dm_agent_isolation"
    own_url = str(settings.mcp.public_url)
    spec = AgentSpec(name="bound", model=ModelRef(provider="selfhosted", id="model"))
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=tenant.platform, external_id="42", tenant=tenant, account=account
        )
        session.add(
            SelfHostedAgentRecord(
                id=agent_id,
                tenant_id=tenant.id,
                name=spec.name,
                spec=spec.model_dump(mode="json"),
                skill_attachments=[],
                revision=1,
                created_at=now,
                updated_at=now,
                archived_at=None,
            )
        )
        routine = await new_routine(
            session, tenant, agent_id=agent_id, created_by_user_id="42", destination_kind="dm"
        )
        await set_routine_private(session, routine.id)
        live = await get_routine(session, routine.id, tenant_id=tenant.id)
        assert live is not None
        fire = await new_routine_execution(
            session,
            tenant_id=tenant.id,
            routine_id=routine.id,
            revision=await revision_now(session, live),
            expires_at=now + timedelta(minutes=5),
        )
        grant = ContainedRun(
            "private_job",
            frozenset({"memory_view", "what_can_i_use"}),
            frozenset(),
            (),
            (),
            agent_id=agent_id,
            own_url=own_url,
        ).granted(
            spec.model_copy(
                update={
                    "mcp_servers": (
                        MCPConnection(
                            name=DAIMON_SERVER_NAME,
                            url=own_url,
                            tool_policy={"allowed_tools": ["memory_view", "what_can_i_use"]},
                        ),
                    )
                }
            )
        )
        bound_fire = (routine.id, fire)
        fire_context = current_intake_execution.set(bound_fire)
        private_context = current_routine_start_private.set(True)
        try:
            token = await mint_agent_mcp_token(
                session,
                account_id=account.id,
                tenant_id=tenant.id,
                agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id),
                label="turn",
                secret=_SECRET,
                now=now,
                ttl_days=120 / 86400,
                chat_execution=True,
                surface="provider_turn",
                platform=tenant.platform,
                channel_id="dm:isolated",
                contained_grant=grant,
                contained_id=fire,
                routine_fire=bound_fire,
            )
        finally:
            current_routine_start_private.reset(private_context)
            current_intake_execution.reset(fire_context)
    access = await DaimonJWTVerifier(secret=_SECRET, sessionmaker=db_session_factory).verify_token(
        token
    )
    assert access is not None
    verified = access.claims[CONTAINED_GRANT_KEY]
    assert isinstance(verified, ContainedGrant)
    identity = contained_identity_from_claims(access.claims, verified)
    assert identity is not None
    runtime = McpRuntime(db_session_factory, no_agents(), settings, DeploymentDefault())
    initial = await decide_contained(runtime, identity)
    assert initial is not None
    # Memory is off when nobody is in the conversation, so it is never in the list.
    assert initial.own_tools[DAIMON_SERVER_NAME] == frozenset({"what_can_i_use"})
    async with db_session_factory.begin() as session:
        local = await session.get(SelfHostedAgentRecord, agent_id)
        assert local is not None
        local.spec = {**local.spec, "metadata": {MA_METADATA_KEY_ISOLATED: "true"}}
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="connections",
            value="off",
            set_by=None,
            surface="cli",
        )
    closed = await decide_contained(runtime, identity)
    assert closed is not None and closed.own_tools[DAIMON_SERVER_NAME] == frozenset()
    async with db_session_factory.begin() as session:
        for target, key in (
            (FeatureTarget("workspace"), "connections"),
            (FeatureTarget("agent", agent_id=agent_id), "agent_connections"),
        ):
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=target,
                key=key,
                value="on",
                set_by=None,
                surface="cli",
            )
    open_again = await decide_contained(runtime, identity)
    assert open_again is not None
    assert open_again.own_tools[DAIMON_SERVER_NAME] == frozenset({"what_can_i_use"})


async def test_eval_world_listing_uses_real_contained_grant(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The eval branch of the mounted connector relay lists only the frozen read."""
    from daimon.testing.eval_world import eval_case, make_eval_principal, make_running_item

    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    settings = door_settings("records").model_copy(
        update={
            "mcp": McpSettings(
                jwt_secret=SecretStr(_SECRET.decode()), public_url=HttpUrl("https://x/mcp")
            ),
            "mcp_identity": McpIdentitySettings(servers=[]),
            "tool_safety": ToolSafetyPolicy(enabled=True),
        }
    )
    now = datetime.now(UTC)
    agent_id = "dm_agent_eval"
    source_url = "https://records.example.test/mcp"
    spec = AgentSpec(
        name="bound",
        model=ModelRef(provider="selfhosted", id="model"),
        mcp_servers=(MCPConnection(name="records", url=source_url),),
    )
    async with db_session_factory.begin() as session:
        principal = await make_eval_principal(session)
        item_id = await make_running_item(
            session,
            principal.tenant_id,
            eval_case(
                {
                    "mcp_servers": [
                        {
                            "name": "records",
                            "kind": "relay",
                            "tools": [
                                {"name": name, "input_schema": {"type": "object"}}
                                for name in ("get_lookup", "secret")
                            ],
                        }
                    ]
                }
            ),
        )
        run_id, channel, origin_id = await _watch_run(
            session,
            principal.tenant_id,
            principal.account_id,
            "cli",
            now,
            "dm",
            agent_id,
        )
        session.add(
            SelfHostedAgentRecord(
                id=agent_id,
                tenant_id=principal.tenant_id,
                name=spec.name,
                spec=spec.model_dump(mode="json"),
                skill_attachments=[],
                revision=1,
                created_at=now,
                updated_at=now,
                archived_at=None,
            )
        )
        relayed = str(relay_url(str(settings.mcp.public_url), "records"))
        grant = ContainedRun(
            "watch_report",
            frozenset(),
            frozenset(),
            (),
            (("records", relayed),),
            (("records", frozenset({"get_lookup"})),),
            agent_id,
            str(settings.mcp.public_url),
            definition_urls=(("records", source_url),),
        ).granted(
            spec.model_copy(
                update={
                    "mcp_servers": (
                        MCPConnection(
                            name="records",
                            url=relayed,
                            tool_policy={"allowed_tools": ["get_lookup"]},
                        ),
                    )
                }
            )
        )
        derived = derive_agent_uuid(tenant_id=principal.tenant_id, ma_agent_id=agent_id)
        token = await mint_agent_mcp_token(
            session,
            account_id=principal.account_id,
            tenant_id=principal.tenant_id,
            agent_id=derived,
            label="turn",
            secret=_SECRET,
            now=now,
            ttl_days=120 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True,
            surface="provider_turn",
            platform="cli",
            channel_id=channel,
            eval_item_id=item_id,
            contained_grant=grant,
            contained_id=run_id,
        )
    with execution_origin(origin_id):
        token = await bind_execution_session(
            db_session_factory,
            token=token,
            secret=_SECRET,
            scope=Scope(
                tenant_id=str(principal.tenant_id),
                account_id=str(principal.account_id),
                principal_id="turn",
                authorization_id="turn",
            ),
            agent_id=derived,
            now=now,
        )
    access = await DaimonJWTVerifier(secret=_SECRET, sessionmaker=db_session_factory).verify_token(
        token
    )
    assert access is not None and access.claims[CONTAINED_GRANT_KEY] is not None
    verified = access.claims[CONTAINED_GRANT_KEY]
    assert isinstance(verified, ContainedGrant)
    identity = contained_identity_from_claims(access.claims, verified)
    assert identity is not None
    runtime = McpRuntime(db_session_factory, no_agents(), settings, DeploymentDefault())
    decision = await decide_contained(runtime, identity)
    assert decision is not None and decision.declared == ()
    app = create_mcp_app(settings=settings, sessionmaker=db_session_factory, anthropic=no_agents())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://x"
    ) as client:
        answer = await client.post(
            "/mcp/connectors/records",
            headers={"Authorization": f"Bearer {token}"},
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
        )
    assert answer.status_code == 200, answer.text
    assert answer.json()["result"]["tools"] == []
