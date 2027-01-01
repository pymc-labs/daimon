"""A contained turn is the live turn's answer cut by its prepared grant."""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from itertools import product
from types import SimpleNamespace
from typing import Any, cast

import httpx
import jwt as pyjwt
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity, contained_identity_from_claims
from daimon.adapters.mcp.auth.verifier import CONTAINED_GRANT_KEY, DaimonJWTVerifier
from daimon.adapters.mcp.connector_relay import CONNECTOR_ROUTE, build_connector_relay
from daimon.adapters.mcp.contained_access import (
    _agent_kept_elsewhere,  # pyright: ignore[reportPrivateUsage]
    decision_claims,
)
from daimon.adapters.mcp.identity_relay import SignedServers
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core._models import (
    AgentDaimonToolAllowlist,
    AgentToolRuleRecord,
    HostCallCard,
    SelfHostedAgentRecord,
    TaskContinuation,
    TurnOrigin,
)
from daimon.core.agent_record_facts import agent_facts
from daimon.core.config import McpIdentitySettings, McpSettings, SignedIdentityServer
from daimon.core.connections.agent_safety import connection_rule
from daimon.core.connections.agent_use import UNCHECKED
from daimon.core.connector_relay import connectors_of, relay_url, relay_verdict
from daimon.core.contained_run import (
    _KINDS,  # pyright: ignore[reportPrivateUsage]
    AgentIdentity,
    ContainedGrant,
    ContainedRun,
    declares_servers,
    definition_now,
)
from daimon.core.continuity.watch_turn import watch_posture
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ISOLATED,
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
)
from daimon.core.features.model_input import DEFAULT_TOOLSET
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    OPENAI_TEMPLATE_MCP_LABEL,
    bind_execution_session,
    mint_agent_mcp_token,
)
from daimon.core.mcp_identity import IdentitySigner, generate_signing_key
from daimon.core.mcp_identity import relay_url as signed_relay_url
from daimon.core.mcp_tool_call import INTERACTIVE_LIMITS, McpToolSession, mcp_tool_session
from daimon.core.own_tools import candidate_old_names
from daimon.core.private_job import PRIVATE_DAIMON_TOOLS
from daimon.core.private_run import private_run_policy
from daimon.core.scope import DeploymentDefault
from daimon.core.signed_server_access import dialled_servers
from daimon.core.stores import connection_approvals
from daimon.core.stores import connections as connection_store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.connections import create_connection
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.turn_origins import create_origin
from daimon.core.tool_safety import ToolAnnotations, ToolCall, ToolSafetyPolicy, decide_tool_call
from daimon.core.turn.approvals import agent_rule_lookup
from daimon.core.turn.runtime_manifest import relayed_connectors
from daimon.core.turn_hold import TurnHold
from daimon.core.turn_origin import execution_origin
from daimon.testing.asgi import mcp_session
from daimon.testing.connection_server import ConnectionServer, public_address, tool
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma import no_agents
from daimon.testing.shared_helpers import door_settings
from mux.contracts.ids import ModelRef, Scope
from mux.contracts.resources import Agent, AgentSpec, MCPConnection, ToolSpec
from mux.profiles import PERSISTENT_WORKSPACE
from pydantic import HttpUrl, JsonValue, SecretStr
from sqlalchemy import event, func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Route

from packages.adapters.mcp.tests.test_door_relay import call_log as call_log
from packages.adapters.mcp.tests.test_door_relay import private_run
from packages.adapters.mcp.tests.test_door_relay import signed_call as signed_call
from packages.adapters.mcp.tests.test_door_relay import wire as wire

from .test_contained_entrances import (
    ALLOWED,
    LiveProvider,
    _watch_run,  # pyright: ignore[reportPrivateUsage]
    provider_agent,
    save_local_agent,
)
from .test_door_decision import ReadSetup
from .test_door_decision import read_setup as read_setup
from .test_signed_evidence import certified_room as certified_room
from .test_signed_evidence import sessions as sessions

_SECRET = b"d" * 32
_STATES = (
    "tool_ask",
    "tool_disabled",
    "server_removed",
    "connection_tool_ask",
    "connection_tool_disabled",
    "connection_paused",
    "connection_removed",
    "connection_yes_withdrawn",
    "isolated_connections_on",
    "isolated_connections_off",
    "tool_now_write",
    "missing_origin",
)
_RULE_KEYS = {"rule_deny": "records/get_summary", "rule_deny_every_tool": "records/*"}
_CLOSES_BOTH = frozenset(
    {"tool_ask", "tool_disabled", "server_removed", "missing_origin", "agent_renamed", "rule_deny"}
)
# Where only the contained credential is refused, and why. What an admin does to the workspace
# connection changes neither credential's way to the agent's own server.
_CLOSES_CONTAINED = {
    "isolated_connections_off": "a session is cut when prepared, so an ordinary turn keeps them",
    "tool_now_write": "a watch only reads; an ordinary call follows the deployment's tool policy",
    "agent_archived": "archived after the run was prepared: a contained run follows it at once, and "
    "no ordinary run can be prepared for an archived agent",
    "shared": "the live asker must be the person the run belongs to",
    "eval": "an eval turn has no live asker",
}
_RECORDS = ("agent_", "local")
_CONNECTORS = ("declared", "both")
_CLAIMS = ("plain", "held", "shared", "eval")
_GRID = tuple(product(_RECORDS, _CONNECTORS, _STATES, _CLAIMS))
_EXCLUDED = {
    case: "a server that is only the agent's own has no connection row"
    for case in _GRID
    if case[1] == "declared" and case[2].startswith("connection_")
}
_SOURCE_URL = "https://records.example.test/mcp"
# The operator also signs in a server of that name. The agent has its own one at the same address
# ("signed"), or has the signed one, by the address Daimon signs at ("signed_address"), which can
# be a workspace connection too ("signed_both"). Daimon signs for a watch's report in a thread; on
# a provider it signs for none in a direct message ("signed_dm"), contained or not.
_AT_SIGNING_ADDRESS = ("signed_address", "signed_both", "signed_dm")
_SIGNED_ROWS = (
    ("agent_", "signed", "server_removed", "plain"),
    ("agent_", "signed", "agent_archived", "plain"),
    ("agent_", "signed", "twin_newer", "plain"),
    *(
        ("agent_", connector, state, "plain")
        for connector in ("declared", "signed_address")
        for state in ("twin_newer", "twin_older", "local_twin_newer", "local_twin_older")
    ),
    *(
        ("local", connector, state, "plain")
        for connector in ("declared", "signed_address")
        for state in ("twin_newer", "twin_older")
    ),
    ("agent_", "declared", "agent_renamed", "plain"),
    ("agent_", "signed_address", "agent_renamed", "plain"),
    *(
        (record, connector, rule, "plain")
        for record, connector, rule in product(
            _RECORDS, ("declared", "signed_address"), ("rule_deny", "rule_deny_every_tool")
        )
    ),
    ("agent_", "signed_dm", "isolated_connections_on", "plain"),
    ("local", "signed_dm", "isolated_connections_on", "plain"),
    *(
        (record, "signed_address", state, claim)
        for record, state, claim in product(_RECORDS, (*_STATES, "agent_archived"), _CLAIMS)
        if not state.startswith("connection_")
    ),
    *(
        (record, "signed_both", state, "plain")
        for record, state in product(_RECORDS, _STATES)
        if state.startswith("connection_")
    ),
)
# Another live agent of the same name, made after or before the turn's, with its own server.
_TWIN_URL = "https://twin.example.test/mcp"
_SIGNED_URL = signed_relay_url("https://x/mcp", "records")
# What the relay tells a call of a server that does not list its agent, and one it never lets run.
_NOT_LISTED = (
    "This agent isn't allowed to use this server. Signing in again won't change that. "
    "An admin can check which agents the server allows."
)
_CANNOT_RUN = "This connector tool can't run here."
_SIGNED_SERVER = SignedIdentityServer(
    name="records", url=_SOURCE_URL, issuer="example", audience="records", agents=("bound",)
)


def _rule(
    tenant_id: uuid.UUID,
    agent_id: str,
    tool_key: str,
    server_url: str,
    *,
    rule: str = "deny",
    channel_id: str | None = None,
) -> AgentToolRuleRecord:
    return AgentToolRuleRecord(
        tenant_id=tenant_id,
        agent_id=agent_id,
        agent_name="bound",
        tool_key=tool_key,
        server_url=server_url,
        channel_id=channel_id,
        rule=rule,
        scope="chat_and_routines",
        revision=1,
        set_by="admin",
        set_at=datetime.now(UTC),
    )


def _signed(connector: str) -> list[dict[str, object]]:
    if connector in _AT_SIGNING_ADDRESS:
        return [_SIGNED_SERVER.model_dump(mode="json")]
    if connector != "signed":
        return []
    (server,) = door_settings("records").mcp_identity.doors
    return [server.model_dump(mode="json") | {"url": _SOURCE_URL}]


_WHOLE_APP = ("agent_", "declared", "isolated_connections_on", "plain")
_LEVELS: Mapping[str, Mapping[str, object]] = {
    "tool_ask": {"enabled": True, "permission_policy": {"type": "always_ask"}},
    "tool_disabled": {"enabled": False, "permission_policy": {"type": "always_allow"}},
}


def test_only_a_watch_may_use_its_agents_own_servers() -> None:
    """The kinds whose calls to a server's own relay address the watch rows below stand for."""
    assert {kind for kind in _KINDS if declares_servers(kind)} == {"watch_report"}


def test_the_grid_leaves_out_only_cells_that_cannot_exist() -> None:
    assert (len(_GRID), len(_EXCLUDED), len(_SIGNED_ROWS)) == (192, 40, 101)


@pytest.mark.parametrize(
    "record,connector,state,claim",
    [
        pytest.param(*case, id="-".join(case))
        for case in (*_GRID, *_SIGNED_ROWS)
        if case not in _EXCLUDED
    ],
)
async def test_live_watch_cut_by_real_grant(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    record: str,
    connector: str,
    state: str,
    claim: str,
) -> None:
    """Two credentials of one run call its declared server before and after one live change."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    agent_id = "agent_differential" if record == "agent_" else "dm_agent_differential"
    settings = door_settings("records").model_copy(
        update={
            "mcp": McpSettings(
                jwt_secret=SecretStr(_SECRET.decode()), public_url=HttpUrl("https://x/mcp")
            ),
            "mcp_identity": McpIdentitySettings.model_validate({"servers": _signed(connector)}),
            "tool_safety": ToolSafetyPolicy(enabled=True, agent_rules=True, effects={}),
        }
    )
    daimon_signs, in_dm = connector in _AT_SIGNING_ADDRESS, connector == "signed_dm"
    source_url = _SIGNED_URL if daimon_signs else _SOURCE_URL
    own_url = "https://x/mcp"
    now = datetime.now(UTC)
    source = AgentSpec(
        name="bound",
        model=ModelRef(
            provider="anthropic" if record == "agent_" else PERSISTENT_WORKSPACE.provider,
            id="model",
        ),
        tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
        mcp_servers=(MCPConnection(name="records", url=source_url),),
    )
    connection_id = None
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        owner = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=tenant.platform, external_id="42", tenant=tenant, account=owner
        )
        await set_role(session, owner.id, Role.ADMIN)
        requester = await make_account(session, tenant=tenant) if claim == "shared" else owner
        run_id, channel, origin_id = await _watch_run(
            session,
            tenant.id,
            owner.id,
            tenant.platform,
            now,
            "new_thread" if claim == "shared" or (daimon_signs and not in_dm) else "dm",
            agent_id,
        )
        if daimon_signs:
            # Daimon signs for a report's turn alone: in the thread it made, under its live claim.
            origin = await session.get(TurnOrigin, origin_id)
            wake = await session.get(TaskContinuation, run_id)
            assert origin is not None and wake is not None
            origin.platform_channel_id = None if in_dm else channel
            wake.status, wake.lease_owner, wake.attempts = "claimed", origin_id.hex, 1
            wake.claimed_at = wake.started_at = now
            wake.lease_expires_at = now + timedelta(minutes=5)
        if claim == "shared":
            await make_platform_principal(
                session,
                platform=tenant.platform,
                external_id="43",
                tenant=tenant,
                account=requester,
            )
            shared_origin = await create_origin(
                session,
                tenant_id=tenant.id,
                account_id=requester.id,
                platform=tenant.platform,
                parent_channel_id="4241",
                thread_id=channel,
                responder_ma_agent_id=agent_id,
                responder_name="bound",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=Role.USER,
                expires_at=now + timedelta(minutes=5),
                now=now,
                sender_foreign=False,
                shared_channel=True,
                attended=False,
            )
            origin_id = shared_origin.id
        if record == "local":
            session.add(
                SelfHostedAgentRecord(
                    id=agent_id,
                    tenant_id=tenant.id,
                    name=source.name,
                    spec=source.model_dump(mode="json"),
                    skill_attachments=[],
                    revision=1,
                    created_at=now,
                    updated_at=now,
                    archived_at=None,
                )
            )
        if connector in ("both", "signed_both"):
            another = await make_account(session, tenant=tenant)
            connection = await create_connection(
                session,
                tenant_id=tenant.id,
                key="records",
                name="Records",
                url=_SOURCE_URL,
                sign_in="none",
                signed_server="records" if daimon_signs else None,
                added_by=another.id if state == "connection_yes_withdrawn" else owner.id,
                preapproved=state != "connection_yes_withdrawn",
            )
            connection_id = connection.id
            await connection_store.note_tools(
                session,
                tenant_id=tenant.id,
                connection_id=connection.id,
                listed=[connection_store.ToolNote("get_summary", "read", {})],
            )
            await connection_store.add_share(
                session,
                tenant_id=tenant.id,
                connection_id=connection.id,
                audience="everyone",
                requested_by=owner.id,
            )
            if state == "connection_yes_withdrawn":
                await connection_approvals.approve(
                    session,
                    tenant_id=tenant.id,
                    account_id=requester.id,
                    connection_id=connection.id,
                )
        ceiling = ContainedRun(
            "watch_report",
            frozenset(),
            frozenset(),
            (),
            (("records", str(relay_url(own_url, "records"))),),
            (("records", frozenset({"get_summary"})),),
            agent_id,
            own_url,
            definition_urls=(("records", source_url),),
            connection_servers=("records",) if connection_id is not None else (),
        )
        daimon = MCPConnection(name="daimon-mcp", url=own_url, tool_policy={"allowed_tools": []})
        mounted = relayed_connectors(
            source,
            daimon,
            provider=PERSISTENT_WORKSPACE.provider,
            relay_on=True,
            public_url=own_url,
            contained=ceiling,
            dialled=await dialled_servers(
                db_session_factory,
                None,
                settings,
                source,
                tenant_id=tenant.id,
                workspace=f"{tenant.platform}:{tenant.external_id}",
                agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id),
                agent_name="bound",
                thread_id=channel,
                public_url=own_url,
            ),
        )
        if in_dm:
            # It is given no address. A grant that held one all the same reads nothing either.
            assert mounted == ()
            policy: dict[str, JsonValue] = {"allowed_tools": ["get_summary"]}
            address = relay_url(own_url, "records")
            mounted = (MCPConnection(name="records", url=address, tool_policy=policy),)
        assert [(server.url, server.tool_policy) for server in mounted] == [
            ("https://x/mcp/connectors/records", {"allowed_tools": ["get_summary"]})
        ]
        grant = ceiling.granted(source.model_copy(update={"mcp_servers": (daimon, *mounted)}))
        derived = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id)
        minted: dict[str, object] = {
            "account_id": owner.id,
            "tenant_id": tenant.id,
            "agent_id": derived,
            "label": OPENAI_TEMPLATE_MCP_LABEL if daimon_signs else "turn",
            "template_turn": daimon_signs,
            "secret": _SECRET,
            "now": now,
            "ttl_days": 120 / 86400,
            "chat_execution": True,
            "surface": "provider_turn",
            "platform": None if claim == "held" else tenant.platform,
            "channel_id": None if claim == "held" else channel,
            "hold": TurnHold(tenant.platform, channel, False) if claim == "held" else None,
            "eval_item_id": uuid.uuid4() if claim == "eval" else None,
        }
        contained_token = await mint_agent_mcp_token(
            session,
            contained_grant=grant,
            contained_id=run_id,
            **minted,  # pyright: ignore[reportArgumentType]
        )
        ordinary_token = await mint_agent_mcp_token(
            session,
            **minted,  # pyright: ignore[reportArgumentType]
        )

    async def bound(token: str) -> str:
        with execution_origin(origin_id):
            return await bind_execution_session(
                db_session_factory,
                token=token,
                secret=_SECRET,
                scope=Scope(
                    tenant_id=str(tenant.id),
                    account_id=str(requester.id),
                    principal_id="turn",
                    authorization_id="turn",
                ),
                agent_id=derived,
                now=now,
                requester_account_id=requester.id if claim == "shared" else None,
            )

    contained_token, ordinary_token = await bound(contained_token), await bound(ordinary_token)
    verifier = DaimonJWTVerifier(secret=_SECRET, sessionmaker=db_session_factory)
    access = await verifier.verify_token(contained_token)
    ordinary_access = await verifier.verify_token(ordinary_token)
    assert access is not None and ordinary_access is not None
    for field in (
        "sub",
        "tenant_id",
        "chat_agent_id",
        "chat_session_id",
        "platform_user_id",
        "requester_account_id",
    ):
        assert access.claims.get(field) == ordinary_access.claims.get(field), field
    verified = access.claims[CONTAINED_GRANT_KEY]
    assert isinstance(verified, ContainedGrant) and verified.to_record() == grant.to_record()
    identity = contained_identity_from_claims(access.claims, verified)
    assert identity is not None and identity.contained_grant is verified
    assert identity.requester_account_id == (requester.id if claim == "shared" else None)
    assert (identity.eval_item_id is not None) is (claim == "eval")
    assert (identity.hold is not None) is (claim == "held")

    live = LiveProvider(provider_agent(agent_id, tenant.id, url=source_url))
    if record == "local" and state in ("twin_newer", "twin_older"):
        live.agent = provider_agent("agent_none", uuid.uuid4())
        client = live.client
    else:
        client = live.client if record == "agent_" else no_agents()
    upstream = ConnectionServer(
        tools=[tool(name, reads=True) for name in ("get_summary", "get_detail")]
    )
    requests: list[tuple[str, str]] = []
    received: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        method = str(json.loads(request.content)["method"]) if request.content else request.method
        requests.append((request.headers["host"], method))
        received.append(request)
        return upstream(request)

    wire = httpx.MockTransport(respond)

    @asynccontextmanager
    async def open_connector(url: str, bearer: str | None) -> AsyncIterator[McpToolSession]:
        async with mcp_tool_session(
            url, bearer, resolve=public_address, transport=wire, limits=INTERACTIVE_LIMITS
        ) as opened:
            yield opened

    key = generate_signing_key()
    signer = SignedServers(
        servers={"records": _SIGNED_SERVER},
        sessionmaker=db_session_factory,
        tokens=IdentitySigner(key, door_names=frozenset()),
        clients={"records": httpx.AsyncClient(transport=wire)},
        clock=lambda: datetime.now(UTC),
        public_url=own_url,
    )

    def told() -> list[tuple[dict[str, str], dict[str, object], JsonValue]]:
        """All that the signed server was sent: headers, signed claims without their stamps, body."""
        seen: list[tuple[dict[str, str], dict[str, object], JsonValue]] = []
        for request in received:
            headers = dict(request.headers)
            claims = pyjwt.decode(
                headers.pop("authorization").removeprefix("Bearer "),
                key.public_key(),
                algorithms=["EdDSA"],
                audience="records",
            )
            stamps = ("iat", "exp", "jti")
            seen.append(
                (
                    headers,
                    {name: value for name, value in claims.items() if name not in stamps},
                    json.loads(request.content) if request.content else None,
                )
            )
        return seen

    async def answered(credential: str, method: str, params: JsonValue) -> str:
        """Each request meets a new relay, so neither credential is answered from what another
        request cached."""
        relay = build_connector_relay(
            McpRuntime(db_session_factory, client, settings, DeploymentDefault()),
            DaimonJWTVerifier(secret=_SECRET, sessionmaker=db_session_factory, settings=settings),
            own_url,
            open_session=open_connector,
            signed=signer if daimon_signs else None,
        )
        app = (
            create_mcp_app(
                settings=settings,
                sessionmaker=db_session_factory,
                anthropic=client,
                connector_open_session=open_connector,
            )
            if whole_app
            else Starlette(routes=[Route("/mcp" + CONNECTOR_ROUTE, relay.handle, methods=["POST"])])
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://x"
        ) as http:
            response = await http.post(
                "/mcp/connectors/records",
                headers={"Authorization": f"Bearer {credential}"},
                json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            )
        return response.text

    async def called(credential: str, name: str = "get_summary") -> tuple[bool, int]:
        """Whether the read came back, and how many tool calls its server got."""
        start = len(requests)
        text = await answered(credential, "tools/call", {"name": name, "arguments": {}})
        sent = requests[start:]
        assert all(host == "records.example.test" for host, _ in sent)
        return f"Done {name}." in text, sent.count(("records.example.test", "tools/call"))

    async def offered(credential: str) -> list[str]:
        listed = json.loads(await answered(credential, "tools/list", {}))
        return [item["name"] for item in listed["result"]["tools"]]

    # One cell counts its reads through the whole app, whose other checks could read the agent too.
    whole_app = (record, connector, state, claim) == _WHOLE_APP
    before_ordinary = await called(ordinary_token)
    ordinary_reads = list(live.reads)
    live.reads.clear()
    ordinary_told = told() if daimon_signs else []
    received.clear()
    before = (before_ordinary, await called(contained_token))
    whole_app = False
    if (record, claim) == ("agent_", "plain"):
        by_id = connector == "signed"  # `finds_agent_by_id`
        assert ordinary_reads == live.reads == ["retrieve" if by_id else "list"]
    if daimon_signs and claim == "plain" and not in_dm:
        assert told() == ordinary_told
        headers, signed_claims, body = ordinary_told[-1]
        assert set(headers) == {
            "host",
            "accept",
            "accept-encoding",
            "connection",
            "content-length",
            "content-type",
            "mcp-protocol-version",
            "user-agent",
        }
        # A report in a thread of its own is signed for the agent and the place, for no person.
        # `room` is what the place's readers are, the same for both.
        assert signed_claims == {
            "iss": "example",
            "aud": "records",
            "agent": str(derived),
            "agent_name": "bound",
            "ws": f"{tenant.platform}:{tenant.external_id}",
            "channel": "9001",
            "room": "contained",
            "wake": "watch_report",
        }
        call: JsonValue = {"name": "get_summary", "arguments": {}}
        assert body == {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": call}
        # The decision itself leaves the server out once the deployment stops serving this agent.
        for agents, kept in (("bound",), ["records"]), (("other",), []):
            entry = _SIGNED_SERVER.model_copy(update={"agents": agents}).model_dump(mode="json")
            serving = settings.model_copy(
                update={"mcp_identity": McpIdentitySettings.model_validate({"servers": [entry]})}
            )
            decision = await decision_claims(
                McpRuntime(db_session_factory, client, serving, DeploymentDefault()), access.claims
            )
            assert decision is not None
            assert [target.connector.key for target in decision.declared] == kept
        # The server has a second read, which the grant does not hold.
        assert [
            (await offered(credential), await called(credential, "get_detail"))
            for credential in (ordinary_token, contained_token)
        ] == [(["get_summary", "get_detail"], (True, 1)), (["get_summary"], (False, 0))]

    async with db_session_factory.begin() as session:
        if state in {"tool_ask", "tool_disabled", "server_removed"} or state.startswith("isolated"):
            isolated = {MA_METADATA_KEY_ISOLATED: "true"} if state.startswith("isolated") else {}
            live.agent = provider_agent(
                agent_id,
                tenant.id,
                url=None if state == "server_removed" else source_url,
                default=_LEVELS.get(state, ALLOWED),
                metadata=isolated,
            )
            if record == "local":
                row = await session.get(SelfHostedAgentRecord, agent_id)
                assert row is not None
                rules: dict[str, JsonValue] = (
                    {"get_summary": "ask" if state == "tool_ask" else "deny"}
                    if state in _LEVELS
                    else {}
                )
                row.spec = source.model_copy(
                    update={
                        "mcp_servers": ()
                        if state == "server_removed"
                        else (MCPConnection(name="records", url=source_url, tool_policy=rules),),
                        "metadata": isolated,
                    }
                ).model_dump(mode="json")
        if "twin" in state:
            made = live.agent.created_at if record == "agent_" else now
            made += timedelta(minutes=1 if state.endswith("newer") else -1)
            if state.startswith("local"):
                await save_local_agent(
                    session,
                    tenant.id,
                    "dm_agent_twin",
                    source.model_copy(
                        update={"mcp_servers": (MCPConnection(name="records", url=_TWIN_URL),)}
                    ),
                )
                row = await session.get(SelfHostedAgentRecord, "dm_agent_twin")
                assert row is not None
                row.created_at = made
            else:
                twin = provider_agent("agent_twin", tenant.id, url=_TWIN_URL)
                live.others.append(twin.model_copy(update={"created_at": made}))
        if state == "agent_renamed":
            metadata = {**live.agent.metadata, MA_METADATA_KEY_NAME: "another"}
            live.agent = live.agent.model_copy(update={"metadata": metadata})
        if state in _RULE_KEYS:
            session.add(_rule(tenant.id, agent_id, _RULE_KEYS[state], source_url))
        if state == "agent_archived":
            live.agent = provider_agent(agent_id, tenant.id, url=source_url, archived=True)
            if record == "local":
                row = await session.get(SelfHostedAgentRecord, agent_id)
                assert row is not None
                row.archived_at = now
        if state.startswith("isolated"):
            for target, key in (
                (FeatureTarget("workspace"), "connections"),
                (FeatureTarget("agent", agent_id=agent_id), "agent_connections"),
            ):
                await set_feature_value(
                    session,
                    tenant_id=tenant.id,
                    target=target,
                    key=key,
                    value="on" if state.endswith("_on") else "off",
                    set_by=None,
                    surface="cli",
                )
        elif state in {"connection_tool_ask", "connection_tool_disabled"}:
            assert connection_id is not None
            assert await connection_store.set_level(
                session,
                tenant_id=tenant.id,
                connection_id=connection_id,
                name="get_summary",
                level="ask" if state == "connection_tool_ask" else "none",
            )
        elif state == "connection_paused":
            assert connection_id is not None
            assert await connection_store.set_paused(
                session,
                tenant_id=tenant.id,
                connection_id=connection_id,
                paused=True,
                by=owner.id,
            )
        elif state == "connection_removed":
            assert connection_id is not None
            assert await connection_store.delete_connection(
                session, tenant_id=tenant.id, connection_id=connection_id
            )
        elif state == "connection_yes_withdrawn":
            assert connection_id is not None
            assert await connection_approvals.stop(
                session, account_id=requester.id, connection_id=connection_id
            )
        elif state == "missing_origin":
            row = await session.get(TurnOrigin, origin_id)
            assert row is not None
            row.expires_at = now - timedelta(seconds=1)
    if state == "tool_now_write":
        settings = settings.model_copy(
            update={
                "tool_safety": ToolSafetyPolicy(
                    enabled=False, effects={"records/get_summary": "write"}
                )
            }
        )
        upstream.tools = [tool("get_summary", reads=False)]

    if state in _RULE_KEYS:
        # The contained credential is not offered what its call would be refused. A rule on every
        # tool of a server is read for a connection, never for a server of the agent's own.
        assert await offered(ordinary_token) == ["get_summary", "get_detail"]
        assert await offered(contained_token) == ([] if state == "rule_deny" else ["get_summary"])
    # `called` also asserts that no server but the turn's own agent's is dialled.
    after = (await called(ordinary_token), await called(contained_token))
    if record == "agent_" and "twin" in state:
        # Not even the definition of another agent is read into the decision.
        decision = await decision_claims(
            McpRuntime(db_session_factory, client, settings, DeploymentDefault()), access.claims
        )
        assert decision is not None
        assert (decision.grant is None) is (state.endswith("newer") and connector != "signed")
    read, refused = (True, 1), (False, 0)
    # A held turn reaches no server of the agent's own, and nothing is signed on a shared
    # one's or in a direct message.
    closed = claim == "held" or (daimon_signs and claim == "shared") or in_dm
    by_name = {"agent_archived", "local_twin_newer"} | (
        {"twin_newer"} if record == "agent_" else set()
    )
    closes_both = _CLOSES_BOTH | (by_name if connector != "signed" else set())
    cut = claim == "plain" and not in_dm
    assert before == (refused if closed else read, read if cut else refused)
    assert after == (
        refused if closed or state in closes_both else read,
        read if cut and state not in closes_both | _CLOSES_CONTAINED.keys() else refused,
    )
    async with db_session_factory() as session:
        assert await session.scalar(select(func.count()).select_from(HostCallCard)) == 0


_JOB_STATES = (
    "connection_tool_ask",
    "connection_tool_disabled",
    "connection_paused",
    "connection_removed",
    "connection_yes_withdrawn",
    "isolated_connections_on",
    "isolated_connections_off",
    "tool_now_write",
    "missing_origin",
    "routine_not_private",
)


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize(
    "record,state",
    [pytest.param(*case, id="-".join(case)) for case in product(_RECORDS, _JOB_STATES)],
)
async def test_live_private_job_cut_by_real_grant(
    read_setup: ReadSetup,
    signed_call: object,
    wire: object,
    call_log: object,
    record: str,
    state: str,
) -> None:
    """Both credentials of one private job read its signed server until a live change, and
    neither does after it."""
    async with private_run(
        read_setup,
        signed_call,
        wire,
        call_log,
        record=record,
        by_yes=state == "connection_yes_withdrawn",
    ) as run:
        assert await run.read(run.ordinary) == (True, 1)
        assert await run.read(run.contained) == (True, 1)
        await run.change(state)
        after = (True, 1) if state == "isolated_connections_on" else (False, 0)
        assert await run.read(run.ordinary) == after
        assert await run.read(run.contained) == after


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("record", _RECORDS)
@pytest.mark.parametrize("turn", ["held", "eval", "declared", "both"])
async def test_a_private_job_that_reads_nothing_reads_nothing_contained(
    read_setup: ReadSetup,
    signed_call: object,
    wire: object,
    call_log: object,
    record: str,
    turn: str,
) -> None:
    """Why the grid above has no such cells: a held turn, an eval turn, and an agent that has
    the signed server as its own are refused with an ordinary credential already."""
    async with private_run(
        read_setup,
        signed_call,
        wire,
        call_log,
        record=record,
        claim=turn if turn in {"held", "eval"} else "plain",
        connector=turn if turn in {"declared", "both"} else "connection",
        own_tools=("now", "use_tool", "what_can_i_use"),
    ) as run:
        assert [server.name for server in run.target.mcp_servers] == ["daimon-mcp"]
        assert await run.read(run.ordinary) == (False, 0)
        assert await run.read(run.contained) == (False, 0)
        # Nor is it shown a way to a read. An eval turn is not the job's own at all.
        listed = await mcp_session(run.app, token=run.contained, method="tools/list")
        names = {item["name"] for item in listed["result"]["tools"]}
        answered, shown = await run.text(run.contained, "what_can_i_use", {})
        if turn == "eval":
            assert (names, answered) == (set(), False)
        else:
            assert (names, answered) == ({"what_can_i_use"}, True)
            assert "read on Tools" not in shown


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("record", _RECORDS)
@pytest.mark.parametrize("change", ["operator_rule", "other_name", "other_workspace"])
async def test_what_the_data_servers_route_refuses_is_not_listed(
    read_setup: ReadSetup,
    signed_call: object,
    wire: object,
    call_log: object,
    record: str,
    change: str,
) -> None:
    """Past the connection's own rules. The operator's list holds the SERVER's name, and a
    connection can have another key than the server it is for."""
    async with private_run(
        read_setup, signed_call, wire, call_log, record=record, key="files",
        own_tools=("now", "use_tool", "what_can_i_use"),
    ) as run:  # fmt: skip
        ordinary, contained = await run.read(run.ordinary), await run.read(run.contained)
        assert (ordinary, contained) == ((True, 1), (True, 1))
        answered, shown = await run.text(run.contained, "what_can_i_use", {})
        assert answered and "read on Tools" in shown
        if change == "operator_rule":
            run.settings.tool_safety = ToolSafetyPolicy(enabled=True, denied=("tools/read",))
        elif change == "other_name":
            await read_setup.change_origin(responder_name="another")
        else:
            held = run.settings.mcp_identity
            (declared,) = held.doors
            moved = {**declared.model_dump(), "workspaces": ["discord:another"]}
            run.settings.mcp_identity = McpIdentitySettings.model_validate(
                {**held.model_dump(), "servers": [moved]}
            )
        ordinary, contained = await run.read(run.ordinary), await run.read(run.contained)
        assert (ordinary, contained) == ((False, 0), (False, 0))
        answered, shown = await run.text(run.contained, "what_can_i_use", {})
        assert answered and "read on Tools" not in shown
        listed = await mcp_session(run.app, token=run.contained, method="tools/list")
        # The operator's rule is on one of the server's two reads, so the way to the other stays.
        names = {item["name"] for item in listed["result"]["tools"]}
        assert ("use_tool" in names) is (change == "operator_rule")


# What the server's list names | the agent's own name, its turn's name for it, whether Daimon made
# it | what the relay answers a call.
_ASKED_BY_NAME: dict[str, tuple[str, str, str, bool, str]] = {
    "another name of the agent": ("analyst", "analyst", "reader", False, _NOT_LISTED),
    "the turn's name": ("reader", "analyst", "reader", False, "Done get_summary."),
    "a built-in name of somebody's agent": ("default", "daimon", "daimon", False, _NOT_LISTED),
    "a built-in name of Daimon's agent": ("default", "daimon", "daimon", True, "Done get_summary."),
}


@pytest.mark.parametrize("case", _ASKED_BY_NAME)
async def test_a_signed_server_knows_a_watchs_agent_by_its_turns_name(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    """The mount, the list and the call give one answer, the ordinary relay's own."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    listed, defined, called, seeded, answer = _ASKED_BY_NAME[case]
    served = answer != _NOT_LISTED
    server = _SIGNED_SERVER.model_copy(update={"agents": (listed,)})
    settings = door_settings("records").model_copy(
        update={
            "mcp": McpSettings(
                jwt_secret=SecretStr(_SECRET.decode()), public_url=HttpUrl("https://x/mcp")
            ),
            "mcp_identity": McpIdentitySettings.model_validate(
                {"servers": [server.model_dump(mode="json")]}
            ),
        }
    )
    own_url, now = "https://x/mcp", datetime.now(UTC)
    metadata = {MA_METADATA_KEY_NAME: called}
    if seeded:
        metadata[MA_METADATA_KEY_MANAGED] = "true"
    source = AgentSpec(
        name=defined,
        model=ModelRef(provider="anthropic", id="model"),
        tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
        mcp_servers=(MCPConnection(name="records", url=_SIGNED_URL),),
        metadata=metadata,
    )
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        owner = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=tenant.platform, external_id="42", tenant=tenant, account=owner
        )
        await set_role(session, owner.id, Role.ADMIN)
        run_id, channel, origin_id = await _watch_run(
            session, tenant.id, owner.id, tenant.platform, now, "new_thread", "agent_named",
            name=called,
        )  # fmt: skip
        origin = await session.get(TurnOrigin, origin_id)
        wake = await session.get(TaskContinuation, run_id)
        assert origin is not None and wake is not None
        origin.platform_channel_id = channel
        wake.status, wake.lease_owner, wake.attempts = "claimed", origin_id.hex, 1
        wake.claimed_at = wake.started_at = now
        wake.lease_expires_at = now + timedelta(minutes=5)
    live = LiveProvider(
        provider_agent("agent_named", tenant.id, name=defined, url=_SIGNED_URL, metadata=metadata)
    )
    derived = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_named")
    address = str(relay_url(own_url, "records"))
    ceiling = ContainedRun(
        "watch_report", frozenset(), frozenset(), (), (("records", address),),
        (("records", frozenset({"get_summary"})),), "agent_named", own_url,
        definition_urls=(("records", _SIGNED_URL),),
    )  # fmt: skip
    daimon = MCPConnection(name="daimon-mcp", url=own_url, tool_policy={"allowed_tools": []})
    mounted = relayed_connectors(
        source,
        daimon,
        provider=PERSISTENT_WORKSPACE.provider,
        relay_on=True,
        public_url=own_url,
        contained=ceiling,
        dialled=await dialled_servers(
            db_session_factory,
            live.client,
            settings,
            source,
            tenant_id=tenant.id,
            workspace=f"{tenant.platform}:{tenant.external_id}",
            agent_id=derived,
            agent_name=called,
            thread_id=channel,
            public_url=own_url,
        ),
    )
    assert [server.url for server in mounted] == ([address] if served else [])
    # A grant that held the address all the same.
    held = MCPConnection(
        name="records", url=address, tool_policy={"allowed_tools": ["get_summary"]}
    )
    grant = ceiling.granted(source.model_copy(update={"mcp_servers": (daimon, held)}))
    async with db_session_factory.begin() as session:
        tokens = [
            await mint_agent_mcp_token(
                session,
                account_id=owner.id,
                tenant_id=tenant.id,
                agent_id=derived,
                label=OPENAI_TEMPLATE_MCP_LABEL,
                template_turn=True,
                secret=_SECRET,
                now=now,
                ttl_days=120 / 86400,  # pyright: ignore[reportArgumentType]
                chat_execution=True,
                surface="provider_turn",
                platform=tenant.platform,
                channel_id=channel,
                contained_grant=frozen,
                contained_id=None if frozen is None else run_id,
            )
            for frozen in (None, grant)
        ]
    with execution_origin(origin_id):
        tokens = [
            await bind_execution_session(
                db_session_factory,
                token=token,
                secret=_SECRET,
                scope=Scope(
                    tenant_id=str(tenant.id),
                    account_id=str(owner.id),
                    principal_id="turn",
                    authorization_id="turn",
                ),
                agent_id=derived,
                now=now,
            )
            for token in tokens
        ]
    upstream = ConnectionServer(tools=[tool("get_summary", reads=True)])
    sent: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return upstream(request)

    runtime = McpRuntime(db_session_factory, live.client, settings, DeploymentDefault())
    verifier = DaimonJWTVerifier(secret=_SECRET, sessionmaker=db_session_factory, settings=settings)
    relay = build_connector_relay(
        runtime,
        verifier,
        own_url,
        signed=SignedServers(
            servers={"records": server},
            sessionmaker=db_session_factory,
            tokens=IdentitySigner(generate_signing_key(), door_names=frozenset()),
            clients={"records": httpx.AsyncClient(transport=httpx.MockTransport(respond))},
            clock=lambda: datetime.now(UTC),
            anthropic=live.client,
            public_url=own_url,
        ),
    )
    app = Starlette(routes=[Route("/mcp" + CONNECTOR_ROUTE, relay.handle, methods=["POST"])])

    async def answered(token: str, method: str, params: JsonValue) -> dict[str, Any]:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://x"
        ) as http:
            response = await http.post(
                "/mcp/connectors/records",
                headers={"Authorization": f"Bearer {token}"},
                json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            )
        return response.json()

    for token, refused in zip(tokens, (_NOT_LISTED, _CANNOT_RUN), strict=True):
        tools = (await answered(token, "tools/list", {}))["result"]["tools"]
        assert [item["name"] for item in tools] == (["get_summary"] if served else [])
        said = await answered(token, "tools/call", {"name": "get_summary", "arguments": {}})
        assert (answer if served else refused) in json.dumps(said), said
    assert bool(sent) is served
    access = await verifier.verify_token(tokens[1])
    assert access is not None
    decision = await decision_claims(runtime, access.claims)
    assert decision is not None
    assert [target.connector.key for target in decision.declared] == (["records"] if served else [])


# The run's kind, whether its turn is on a provider, and its agent's own servers ("records" is a
# registered data server, "files" is not) | while the turn's name still means its agent, and once
# a newer agent has that name: the servers whose calls find the run's agent, or None where it has
# none at all, and what the provider was asked.
_FOUND: dict[tuple[str, bool, tuple[str, ...]], tuple[tuple[object, list[str]], ...]] = {
    ("watch_report", True, ("records",)): (
        ({"records"}, ["retrieve"]), ({"records"}, ["retrieve"]),
    ),
    ("watch_report", True, ("files",)): (({"files"}, ["list"]), (None, ["list"])),
    ("watch_report", True, ("files", "records")): (
        ({"files", "records"}, ["list"]), ({"records"}, ["list", "retrieve"]),
    ),
    ("watch_report", False, ("records",)): (({"records"}, ["list"]), (None, ["list"])),
    ("private_job", True, ()): ((set[str](), ["retrieve"]), (set[str](), ["retrieve"])),
}  # fmt: skip


@pytest.mark.parametrize("case", _FOUND, ids=str)
async def test_a_newer_agent_of_the_name_takes_only_the_servers_found_by_name(
    db_session_factory: async_sessionmaker[AsyncSession],
    case: tuple[str, bool, tuple[str, ...]],
) -> None:
    """The choice belongs to the server and the turn, and never gives another agent's servers."""
    (kind, provider_turn, servers), tenant_id = case, uuid.uuid4()
    live = LiveProvider(provider_agent("agent_bound", tenant_id))
    bound = live.agent
    assert bound is not None
    runtime = McpRuntime(
        db_session_factory, live.client, door_settings("records"), DeploymentDefault()
    )
    identity = AuthIdentity(
        tenant_id=tenant_id,
        account_id=uuid.uuid4(),
        role=Role.USER,
        platform="discord",
        external_id="1",
        no_confirmation_surface=provider_turn,
    )
    grant = ContainedGrant(
        kind, frozenset(), frozenset(), (),
        tuple((key, str(relay_url("https://x/mcp", key))) for key in servers),
        tuple((key, frozenset({"get_summary"})) for key in servers), "agent_bound",
        definition_urls=tuple((key, _SOURCE_URL) for key in servers),
    )  # fmt: skip
    asking = cast(Any, SimpleNamespace(origin=SimpleNamespace(responder_name="bound")))

    async def found() -> tuple[object, list[str]]:
        live.reads.clear()
        read = await _agent_kept_elsewhere(runtime, identity, asking, grant)
        assert read is None or read[1].id == read[0].ref.id == "agent_bound"
        return None if read is None else set(read[2]), list(live.reads)

    twin = provider_agent("agent_twin", tenant_id, url=_TWIN_URL)
    before = await found()
    live.others.append(
        twin.model_copy(update={"created_at": bound.created_at + timedelta(minutes=1)})
    )
    assert (before, await found()) == _FOUND[case]


_OWN = ("now", "where_am_i")
# What an admin or the operator says of one of Daimon's own tools | whether an ordinary
# credential's call of `now` runs, whether a contained one's does | what the contained one lists.
_RULES: dict[str, tuple[bool, bool, list[str]]] = {
    "no_rule": (True, True, ["now", "where_am_i"]),
    "allow": (True, True, ["now", "where_am_i"]),
    "deny": (False, False, ["where_am_i"]),
    "ask": (False, False, ["where_am_i"]),
    "deny_every_tool": (False, False, []),
    "deny_in_another_room": (True, True, ["now", "where_am_i"]),
    "deny_with_rules_off": (True, True, ["now", "where_am_i"]),
    "denied_by_the_operator": (False, False, ["where_am_i"]),
}


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("record", _RECORDS)
@pytest.mark.parametrize("rule", _RULES)
async def test_a_live_rule_refuses_the_same_call_and_is_not_listed(
    read_setup: ReadSetup,
    signed_call: object,
    wire: object,
    call_log: object,
    record: str,
    rule: str,
) -> None:
    """Through the whole app, with a rule saved after both credentials were made."""
    async with private_run(
        read_setup, signed_call, wire, call_log, record=record, own_tools=_OWN
    ) as run:
        run.settings.tool_safety = ToolSafetyPolicy(
            enabled=True,
            agent_rules=rule != "deny_with_rules_off",
            denied=("daimon-mcp/now",) if rule == "denied_by_the_operator" else (),
        )
        run.app = create_mcp_app(
            settings=run.settings, sessionmaker=read_setup.sessions, anthropic=run.live.client
        )

        async def seen() -> tuple[bool, bool, list[str]]:
            listed = await mcp_session(run.app, token=run.contained, method="tools/list")
            return (
                (await run.text(run.ordinary, "now", {}))[0],
                (await run.text(run.contained, "now", {}))[0],
                sorted(item["name"] for item in listed["result"]["tools"]),
            )

        if rule != "denied_by_the_operator":
            assert await seen() == (True, True, ["now", "where_am_i"])
        if rule not in {"no_rule", "denied_by_the_operator"}:
            async with read_setup.sessions.begin() as session:
                session.add(
                    _rule(
                        read_setup.room.tenant_id,
                        run.agent_id,
                        "daimon-mcp/*" if rule == "deny_every_tool" else "daimon-mcp/now",
                        str(run.settings.mcp.public_url),
                        rule=rule if rule in {"allow", "ask"} else "deny",
                        channel_id="4299" if rule == "deny_in_another_room" else None,
                    )
                )
        assert await seen() == _RULES[rule]


def test_no_argument_changes_what_a_rule_says_of_a_private_jobs_tool() -> None:
    """Why a listing, which has no arguments, can answer for every call."""
    assert {tool for tool in PRIVATE_DAIMON_TOOLS if candidate_old_names(tool, None)} == set()


# The same of a read of the workspace connection, whose rules count with the switch off too.
_CONNECTION_RULES: dict[str, tuple[bool, bool, list[str]]] = {
    "no_rule": (True, True, ["read", "summary"]),
    "allow": (True, True, ["read", "summary"]),
    "deny": (False, False, ["summary"]),
    "ask": (False, False, ["summary"]),
    "deny_every_tool": (False, False, []),
    "deny_in_another_room": (True, True, ["read", "summary"]),
    "deny_with_rules_off": (False, False, ["summary"]),
    "denied_by_the_operator": (False, False, ["summary"]),
}


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("record", _RECORDS)
@pytest.mark.parametrize("rule", _CONNECTION_RULES)
async def test_a_connections_tool_that_a_rule_refuses_is_not_shown(
    read_setup: ReadSetup,
    signed_call: object,
    wire: object,
    call_log: object,
    record: str,
    rule: str,
) -> None:
    """`use_tool` with both credentials against the contained one's `what_can_i_use`."""
    async with private_run(
        read_setup,
        signed_call,
        wire,
        call_log,
        record=record,
        own_tools=("use_tool", "what_can_i_use"),
    ) as run:
        rules_on = rule != "deny_with_rules_off"
        run.settings.tool_safety = ToolSafetyPolicy(enabled=True, agent_rules=rules_on)

        async def seen() -> tuple[bool, bool, list[str]]:
            done, shown = await run.text(run.contained, "what_can_i_use", {})
            assert done, shown
            ordinary, contained = await run.read(run.ordinary), await run.read(run.contained)
            assert (ordinary[1], contained[1]) == (int(ordinary[0]), int(contained[0]))
            return ordinary[0], contained[0], re.findall(r"^  (\w+) on Tools", shown, re.M)

        # The server was not yet asked about its other read, which the run holds too.
        assert await seen() == (True, True, ["read", "summary"])
        if rule == "denied_by_the_operator":
            run.settings.tool_safety = ToolSafetyPolicy(
                enabled=True, agent_rules=True, denied=("tools/read",)
            )
        elif rule != "no_rule":
            async with read_setup.sessions.begin() as session:
                session.add(
                    _rule(
                        read_setup.room.tenant_id,
                        run.agent_id,
                        "tools/*" if rule == "deny_every_tool" else "tools/read",
                        run.wire.url,
                        rule=rule if rule in {"allow", "ask"} else "deny",
                        channel_id="4299" if rule == "deny_in_another_room" else None,
                    )
                )
        assert await seen() == _CONNECTION_RULES[rule]
        if not _CONNECTION_RULES[rule][1]:
            use = {"connection": "tools", "tool": "read", "arguments": {}}
            # An ask is a refusal too: nobody is there.
            said = "A rule stops this tool here. Ask an admin."
            assert await run.text(run.ordinary, "use_tool", use) == (False, said)
            said = (
                "This run can't use this read now: it was closed here, or Daimon couldn't check "
                "it. Nothing was done."
            )
            # A contained run with nothing left to use has no `use_tool` either.
            if rule == "deny_every_tool":
                said = "use_tool isn't available here. Nothing was done."
            assert await run.text(run.contained, "use_tool", use) == (False, said)


_LISTERS_AND_USES = (
    "use_tool", "what_can_i_use", "load_skill", "list_loadable_skills", "find_tools",
)  # fmt: skip
# A rule on the tool of Daimon's that a use goes through | does the connection's read run,
# ordinary and contained | what `what_can_i_use` shows of it | does the skill load, ordinary and
# contained | does `list_loadable_skills` show it.
_ENCLOSING_RULES: dict[str, tuple[bool, bool, list[str], bool, bool, bool]] = {
    "no_rule": (True, True, ["read", "summary"], True, True, True),
    "allow daimon-mcp/use_tool": (True, True, ["read", "summary"], True, True, True),
    "deny daimon-mcp/use_tool": (False, False, [], True, True, True),
    "ask daimon-mcp/use_tool": (False, False, [], True, True, True),
    "deny daimon-mcp/load_skill": (True, True, ["read", "summary"], False, False, False),
    "ask daimon-mcp/load_skill": (True, True, ["read", "summary"], False, False, False),
    "deny daimon-mcp/*": (False, False, [], False, False, False),
    "unlisted daimon-mcp/use_tool": (True, False, [], True, True, True),
    # It carries skills, so it has the loader whatever its agent lists. A rule closes that too.
    "unlisted daimon-mcp/load_skill": (True, True, ["read", "summary"], True, True, True),
    "unlisted_deny daimon-mcp/load_skill": (True, True, ["read", "summary"], False, False, False),
    "operator daimon-mcp/use_tool": (False, False, [], True, True, True),
    "operator daimon-mcp/load_skill": (True, True, ["read", "summary"], False, False, False),
}


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("record", _RECORDS)
@pytest.mark.parametrize("rule", _ENCLOSING_RULES)
async def test_nothing_is_shown_whose_way_in_a_rule_closed(
    read_setup: ReadSetup,
    signed_call: object,
    wire: object,
    call_log: object,
    record: str,
    rule: str,
) -> None:
    """A connection's tool runs through `use_tool` and a skill loads through `load_skill`."""
    level, _, key = rule.partition(" ")
    # Before the app is made: its middleware keeps the policy it was given.
    cast(Any, signed_call).settings.tool_safety = ToolSafetyPolicy(
        enabled=True, agent_rules=True, denied=(key,) if level == "operator" else ()
    )
    async with private_run(
        read_setup, signed_call, wire, call_log, record=record, own_tools=_LISTERS_AND_USES
    ) as run:
        skill = run.skills[0]

        async def seen() -> tuple[bool, bool, list[str], bool, bool, bool]:
            _, tools = await run.text(run.contained, "what_can_i_use", {})
            _, skills = await run.text(run.contained, "list_loadable_skills", {})
            # No private job may search, whatever its grant names.
            done, found = await run.text(run.contained, "find_tools", {"query": "read"})
            assert not done and " on Tools" not in found
            reads = [await run.read(token) for token in (run.ordinary, run.contained)]
            assert [sent for _, sent in reads] == [int(done) for done, _ in reads]
            loads = [
                (await run.text(token, "load_skill", {"name": skill}))[0]
                for token in (run.ordinary, run.contained)
            ]
            shown = re.findall(r"^  (\w+) on Tools", tools, re.M)
            return reads[0][0], reads[1][0], shown, loads[0], loads[1], skill in skills

        # The server was not yet asked about its other read, which the run holds too.
        first = await seen()
        if level != "operator":
            assert first == (True, True, ["read", "summary"], True, True, True)
        if level in {"allow", "ask", "deny", "unlisted_deny"}:
            async with read_setup.sessions.begin() as session:
                session.add(
                    _rule(
                        read_setup.room.tenant_id,
                        run.agent_id,
                        key,
                        str(run.settings.mcp.public_url),
                        rule=level.removeprefix("unlisted_"),
                    )
                )
        if level.startswith("unlisted"):
            async with read_setup.sessions.begin() as session:
                session.add(
                    AgentDaimonToolAllowlist(
                        tenant_id=read_setup.room.tenant_id,
                        agent_id=derive_agent_uuid(
                            tenant_id=read_setup.room.tenant_id, ma_agent_id=run.agent_id
                        ),
                        tool_names=[t for t in _LISTERS_AND_USES if f"daimon-mcp/{t}" != key],
                    )
                )
        assert await seen() == _ENCLOSING_RULES[rule]
        # The tool that lists is closed by its own rule alone.
        answered, _ = await run.text(run.contained, "what_can_i_use", {})
        assert answered is (rule != "deny daimon-mcp/*")


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("default", [True, False], ids=["every-tool-on", "named-tools-on"])
async def test_a_private_job_loses_a_tool_its_agent_turns_off_while_it_runs(
    read_setup: ReadSetup, signed_call: object, wire: object, call_log: object, default: bool
) -> None:
    """What the server recorded of the agent's tools is as old as its last session, so the
    credential made before the edit is checked against the agent itself."""
    names = ("what_can_i_use", "use_tool")
    async with private_run(read_setup, signed_call, wire, call_log, own_tools=names) as run:
        whole = run.live.agent.model_dump(mode="json")

        def turn(what_can_i_use: bool) -> None:
            daimon = {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": {"enabled": default, "permission_policy": _ALWAYS},
                "configs": [
                    {"name": name, "enabled": on, "permission_policy": _ALWAYS}
                    for name, on in (("what_can_i_use", what_can_i_use), ("use_tool", True))
                ],
            }
            run.live.agent = type(run.live.agent).model_validate({**whole, "tools": [daimon]})

        turn(True)
        assert (await run.text(run.contained, "what_can_i_use", {}))[0] is True
        turn(False)
        assert await run.text(run.contained, "what_can_i_use", {}) == (
            False,
            "what_can_i_use isn't available here. Nothing was done.",
        )
        assert await run.read(run.contained) == (True, 1)
        # Nobody can tell whether its agent is gone.
        there, run.live.agent = run.live.agent, None
        assert await run.text(run.contained, "what_can_i_use", {}) == (
            False,
            "Couldn't find this run's agent, or couldn't read it just now. Nothing was done. Try "
            "again, and if it stays like this, ask the routine's owner to start it again.",
        )
        run.live.agent = there
        # Its agent is gone, and so is the run.
        run.live.agent = run.live.agent.model_copy(update={"archived_at": datetime.now(UTC)})
        assert await run.text(run.contained, "what_can_i_use", {}) == (
            False,
            "This routine run is no longer available. Ask its owner to start it again.",
        )


_ALWAYS = {"type": "always_allow"}


_NO_RULES = (
    'Refused: could not check this agent\'s tool rules for "Check the time". Nothing was done.'
)
_NO_SETTINGS = "Couldn't check whether this tool is turned on here. Nothing was done. Try again."
_SETTINGS = "SELECT tenants.feature_revision"


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize(
    ("unread", "tool", "ordinary", "contained"),
    [
        ("agent_tool_rules", "now", _NO_RULES, _NO_RULES),
        (_SETTINGS, "read_daimon_docs", _NO_SETTINGS, _NO_SETTINGS),
        # No feature controls it, so an ordinary call reads no setting for it.
        (_SETTINGS, "now", None, _NO_SETTINGS),
        ("FROM connections", "use_tool", UNCHECKED, _NO_SETTINGS),
    ],
    ids=["rules", "settings-of-the-tool", "settings-of-other-tools", "connections"],
)
async def test_a_tool_that_cannot_be_checked_is_not_said_to_be_off(
    read_setup: ReadSetup,
    signed_call: object,
    wire: object,
    call_log: object,
    unread: str,
    tool: str,
    ordinary: str | None,
    contained: str | None,
) -> None:
    """None where the tool still answers."""
    own = ("now", "read_daimon_docs", "use_tool")
    use = {"connection": "tools", "tool": "read", "arguments": {}} if tool == "use_tool" else {}
    async with private_run(read_setup, signed_call, wire, call_log, own_tools=own) as run:
        run.settings.tool_safety = ToolSafetyPolicy(enabled=True, agent_rules=True)
        run.app = create_mcp_app(
            settings=run.settings, sessionmaker=read_setup.sessions, anthropic=run.live.client
        )
        assert (await run.text(run.contained, "now", {}))[0] is True
        met: list[bool] = []

        def unreadable(_c: object, _cursor: object, statement: str, *_rest: object) -> None:
            if unread in statement:
                met[-1] = True
                raise SQLAlchemyError("it cannot be read")

        event.listen(read_setup.engine.sync_engine, "before_cursor_execute", unreadable)
        try:
            said: list[str | None] = []
            for credential in (run.ordinary, run.contained):
                met.append(False)
                done, words = await run.text(credential, tool, use)
                said.append(None if done else words)
        finally:
            event.remove(read_setup.engine.sync_engine, "before_cursor_execute", unreadable)
        assert said == [ordinary, contained]
        assert met == [ordinary is not None, contained is not None], "each refusal met the block"


def _custom(version: str) -> dict[str, str]:
    return {"type": "custom", "skill_id": "", "version": version}


_READ_ASKS = [_custom("1")]
_READ_ASKS_FIRST = {
    "type": "agent_toolset_20260401",
    "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
    "configs": [
        {"name": "read", "enabled": True, "permission_policy": {"type": "always_ask"}},
    ],
}


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize(
    ("after", "off", "loads"),
    [
        ([], None, True),
        ([_custom("2")], None, True),
        ([_custom("1")], "agent_skills", True),
        (_READ_ASKS, None, False),
        # The run's provider opens no skill with the read tool, unlike its agent's own.
        ([_custom("1")], "tool.read", True),
    ],
    ids=["removed", "at-another-version", "turned-off", "read-now-asks", "read-off"],
)
async def test_a_granted_skill_loads_as_a_session_keeps_it(
    read_setup: ReadSetup,
    signed_call: object,
    wire: object,
    call_log: object,
    after: list[dict[str, str]],
    off: str | None,
    loads: bool,
) -> None:
    """Admission selected the run's skills once, as a session is made with its own: an edit of
    the agent takes none away. Its read tool set to ask does, for nobody is there to say yes."""
    async with private_run(read_setup, signed_call, wire, call_log) as run:
        skill, provider = run.skills[0], run.live
        whole = provider.agent.model_dump(mode="json")

        def give(skills: list[dict[str, str]]) -> None:
            now = {
                "skills": [{**one, "skill_id": one["skill_id"] or skill} for one in skills],
                "tools": [_READ_ASKS_FIRST] if skills is _READ_ASKS else whole["tools"],
            }
            provider.agent = type(provider.agent).model_validate({**whole, **now})

        async def load(credential: str) -> tuple[bool, bool]:
            done, said = await run.text(credential, "load_skill", {"name": skill})
            return done, "Read the guide." in said

        give([_custom("1")])
        assert await load(run.contained) == (True, True)
        give(after)
        if off is not None:
            async with read_setup.sessions.begin() as session:
                await set_feature_value(
                    session, tenant_id=read_setup.room.tenant_id, key=off, value="off",
                    target=FeatureTarget("workspace"), set_by=None, surface="chat",
                )  # fmt: skip
        assert await load(run.contained) == (loads, loads)
        assert await load(run.ordinary) == (True, True), "an ordinary conversation keeps it too"


_DAIMON = ToolSpec(name="daimon-mcp", kind="mcp_toolset", permission="auto")
_BASH = ToolSpec(name="bash", kind="builtin", permission="auto")
_READ_ASK = ToolSpec(name="read", kind="builtin", permission="ask")


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize(
    ("provider", "tools", "ordinary", "contained"),
    [
        ("selfhosted", (_DAIMON,), True, True),
        ("gemini", (_DAIMON, _BASH), True, True),
        ("openai", (_DAIMON, _BASH), True, True),
        ("selfhosted", (_DAIMON, _READ_ASK), True, False),
        ("gemini", (_DAIMON, _READ_ASK), True, False),
        # Of Daimon's tools the run then has the loader alone, for the skill.
        ("gemini", None, True, True),
        ("selfhosted", None, True, True),
    ],
    ids=[
        "selfhosted-no-read", "gemini-no-read", "openai-no-read", "selfhosted-read-asks",
        "gemini-read-asks", "gemini-no-tool-list", "selfhosted-no-tool-list",
    ],
)  # fmt: skip
async def test_an_agent_daimon_keeps_has_its_skill_unless_read_asks_a_person(
    read_setup: ReadSetup,
    signed_call: object,
    wire: object,
    call_log: object,
    provider: str,
    tools: tuple[ToolSpec, ...] | None,
    ordinary: bool,
    contained: bool,
) -> None:
    """The same saved agent, at the grant and then at one load, beside an ordinary session.
    A tool its list leaves out is off, and that is nobody's wish to be asked."""
    async with private_run(read_setup, signed_call, wire, call_log, record="local") as run:
        room, skill, place = (
            read_setup.room,
            run.skills[0],
            run.access.claims[CONTAINED_GRANT_KEY].binding,
        )
        model = ModelRef(provider=provider, id="example")
        spec = run.source.model_copy(update={"tools": tools, "model": model})
        async with read_setup.sessions.begin() as session:
            await save_local_agent(session, room.tenant_id, run.agent_id, spec)
        kept = await definition_now(
            read_setup.sessions, AgentIdentity(room.tenant_id, run.agent_id)
        )
        assert isinstance(kept, Agent)
        agent = agent_facts(kept, tenant_id=str(room.tenant_id))
        policy, _ = await private_run_policy(
            read_setup.sessions, run.settings, run.skill_client, tenant_id=room.tenant_id,
            account_id=room.caller.person, agent=agent, skills=agent.skills,
            toolset=DEFAULT_TOOLSET,
            routine_id=run.routine_id, execution_id=place.id, platform="discord",
            scope_id=place.channel_id,
        )  # fmt: skip
        assert policy.skills == (((skill, "1"),) if contained else ())
        loaded = [
            "Read the guide." in (await run.text(token, "load_skill", {"name": skill}))[1]
            for token in (run.ordinary, run.contained)
        ]
        assert loaded == [ordinary, contained]


class _Unread(dict[str, object]):
    """Arguments that nothing may look at."""

    def _fail(self, *_: object) -> object:
        raise AssertionError("a rule read a call's arguments")

    __getitem__ = __iter__ = __len__ = __contains__ = get = keys = items = values = _fail  # pyright: ignore[reportAssignmentType]


@pytest.mark.parametrize(
    "rule,runs", [(None, True), ("allow", True), ("ask", False), ("deny", False)]
)
async def test_no_rule_of_an_outside_server_reads_a_calls_arguments(
    db_session_factory: async_sessionmaker[AsyncSession], rule: str | None, runs: bool
) -> None:
    """Why a listing answers for every call to the agent's own server or to a connection."""
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        if rule is not None:
            key = "records/get_summary"
            session.add(_rule(tenant.id, "agent_rules", key, _SOURCE_URL, rule=rule))
    policy = ToolSafetyPolicy(enabled=True, agent_rules=True)
    lookup = agent_rule_lookup(
        db_session_factory,
        tenant_id=tenant.id,
        agent_id="agent_rules",
        server_urls={"records": _SOURCE_URL},
    )
    call = ToolCall(
        tool_use_id="call", server_name="records", tool_name="get_summary", input={}
    ).model_copy(update={"input": _Unread()})
    (connector,) = connectors_of(
        AgentSpec(
            name="bound",
            model=ModelRef(provider="anthropic", id="model"),
            tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
            mcp_servers=(MCPConnection(name="records", url=_SOURCE_URL),),
        )
    ).values()
    relayed = await relay_verdict(policy, connector, call, attended=False, rules_for=lookup)
    found, unread = await connection_rule(policy, call, lookup)
    connected = decide_tool_call(
        policy,
        call,
        attended=False,
        agent_rule=found,
        annotations=ToolAnnotations(read_only_hint=True),
    )
    assert not unread
    assert (await watch_posture(policy, rules_for=lookup).decide(call)).allow is runs
    assert (relayed.verdict == "run", connected.outcome == "allow") == (runs, runs)
