"""A contained turn is the live turn's answer cut by its prepared grant."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from itertools import product

import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.resolver import AuthIdentity, contained_identity_from_claims
from daimon.adapters.mcp.auth.verifier import CONTAINED_GRANT_KEY, DaimonJWTVerifier
from daimon.adapters.mcp.contained_access import decide_contained
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._live_asker import live_asker
from daimon.adapters.mcp.tools.connection_use import look
from daimon.core._models import SelfHostedAgentRecord
from daimon.core.config import McpIdentitySettings, McpSettings
from daimon.core.connections.deps import build as build_connection_deps
from daimon.core.connector_relay import connectors_of, relay_url
from daimon.core.contained_run import ContainedGrant, ContainedRun
from daimon.core.defaults.metadata import MA_METADATA_KEY_ISOLATED
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.features.toolset import place_toolset
from daimon.core.lead_intake_execution import (
    current_intake_execution,
    current_routine_start_private,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import bind_execution_session, mint_agent_mcp_token
from daimon.core.private_job import attached_reads, tools_digest
from daimon.core.routine_approval import revision_now
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import connections as connection_store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.connections import create_connection, delete_connection
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import get_feature_value, set_feature_value
from daimon.core.stores.routines import get_routine
from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
from daimon.core.turn_hold import TurnHold
from daimon.core.turn_origin import execution_origin
from daimon.testing.builders import new_routine, new_routine_execution, set_routine_private
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma import no_agents
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_helpers import door_settings
from fastmcp.exceptions import ToolError
from mux.contracts.ids import ModelRef, Scope
from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_contained_entrances import _watch_run  # pyright: ignore[reportPrivateUsage]

_SECRET = b"d" * 32
_STATES = (
    "tool_ask",
    "tool_disabled",
    "connection_removed",
    "isolated_connections_on",
    "isolated_connections_off",
    "tool_now_write",
)
_KINDS = ("private_job", "watch_report")
_RECORDS = ("agent_", "local")
_CONNECTORS = ("declared", "connection", "both")
_CLAIMS = ("held", "shared", "eval")


def _excluded(kind: str, record: str, connector: str, state: str, claim: str) -> str | None:
    if kind == "private_job" and claim == "shared":
        return "a private fire has one owner and no shared requester"
    if connector == "declared" and state == "connection_removed":
        return "a declared-only server has no connection row to remove"
    if record == "agent_" and state in {"tool_ask", "tool_disabled"} and connector == "declared":
        return "a first-provider definition is held as prepared during this run"
    return None


_GRID = tuple(product(_KINDS, _RECORDS, _CONNECTORS, _STATES, _CLAIMS))
_BASELINE = tuple(product(_KINDS, _RECORDS, _CONNECTORS, _STATES, ("plain",)))
_EXCLUDED = {
    case: reason for case in (*_GRID, *_BASELINE) if (reason := _excluded(*case)) is not None
}
assert len(_GRID) == 216


def _rows() -> list[object]:
    return [
        pytest.param(
            *case,
            marks=pytest.mark.skip(reason=_EXCLUDED[case]) if case in _EXCLUDED else (),
            id="-".join(case),
        )
        for case in (*_GRID, *_BASELINE)
    ]


def test_exclusions_name_each_impossible_cell() -> None:
    assert all(reason and case in (*_GRID, *_BASELINE) for case, reason in _EXCLUDED.items())
    assert len(_EXCLUDED) == sum(_excluded(*case) is not None for case in (*_GRID, *_BASELINE))


@pytest.mark.parametrize("kind,record,connector,state,claim", _rows())
async def test_live_turn_cut_by_real_grant(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    record: str,
    connector: str,
    state: str,
    claim: str,
) -> None:
    """The row state, grant, verifier and turn all belong to this generated cell."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    agent_id = "agent_differential" if record == "agent_" else "dm_agent_differential"
    source_url = (
        "https://receiver.example/mcp"
        if kind == "private_job"
        else "https://records.example.test/mcp"
    )
    base = door_settings("records")
    if kind == "private_job":
        door = base.mcp_identity.doors[0].model_dump(mode="json") | {"channel_scoped": False}
        identity_settings = McpIdentitySettings.model_validate({"servers": [door]})
    else:
        identity_settings = McpIdentitySettings.model_validate({"servers": []})
    settings = base.model_copy(
        update={
            "mcp": McpSettings(
                jwt_secret=SecretStr(_SECRET.decode()), public_url=HttpUrl("https://x/mcp")
            ),
            "mcp_identity": identity_settings,
            "tool_safety": ToolSafetyPolicy(
                enabled=True,
                agent_rules=True,
                effects={},
            ),
        }
    )
    now = datetime.now(UTC)
    source = AgentSpec(
        name="bound",
        model=ModelRef(provider="anthropic" if record == "agent_" else "selfhosted", id="model"),
        tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
        mcp_servers=(MCPConnection(name="records", url=source_url),)
        if connector in {"declared", "both"}
        else (),
        metadata={MA_METADATA_KEY_ISOLATED: "true"} if state.startswith("isolated_") else {},
    )
    connection_id = None
    origin_id = None
    routine_fire = None
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(
            session, workspace_id="example" if kind == "private_job" else None
        )
        owner = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=tenant.platform, external_id="42", tenant=tenant, account=owner
        )
        await set_role(session, owner.id, Role.ADMIN)
        requester = await make_account(session, tenant=tenant) if claim == "shared" else owner
        if kind == "private_job":
            routine = await new_routine(
                session, tenant, agent_id=agent_id, created_by_user_id="42", destination_kind="dm"
            )
            await set_routine_private(session, routine.id)
            live_routine = await get_routine(session, routine.id, tenant_id=tenant.id)
            assert live_routine is not None
            run_id = await new_routine_execution(
                session,
                tenant_id=tenant.id,
                routine_id=routine.id,
                revision=await revision_now(session, live_routine),
                expires_at=now + timedelta(minutes=5),
                tools_digest=tools_digest(settings),
            )
            routine_fire = (routine.id, run_id)
            channel = "dm:differential"
        else:
            run_id, channel, origin_id = await _watch_run(
                session, tenant.id, owner.id, tenant.platform, now, "dm", agent_id
            )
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
        if connector in {"connection", "both"}:
            connection = await create_connection(
                session,
                tenant_id=tenant.id,
                key="records",
                name="Records",
                url=source_url,
                sign_in="signed" if kind == "private_job" else "none",
                signed_server="records" if kind == "private_job" else None,
                added_by=owner.id,
                preapproved=True,
            )
            connection_id = connection.id
        relayed = str(relay_url(str(settings.mcp.public_url), "records"))
        own: frozenset[str] = (
            frozenset({"now", "what_can_i_use", "use_tool"})
            if kind == "private_job"
            else frozenset()
        )
        grant = ContainedRun(
            kind,
            own,
            frozenset(),
            (),
            (("records", relayed),),
            (("records", frozenset({"get_summary"})),),
            agent_id,
            str(settings.mcp.public_url),
            definition_urls=(("records", source_url),),
            connection_servers=("records",) if connector in {"connection", "both"} else (),
            prepared_definition=source.model_dump(mode="json") if record == "agent_" else None,
        ).granted(
            source.model_copy(
                update={
                    "mcp_servers": (
                        MCPConnection(
                            name="records",
                            url=relayed,
                            tool_policy={"allowed_tools": ["get_summary"]},
                        ),
                    )
                }
            )
        )
        derived = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id)
        eval_item_id = uuid.uuid4() if claim == "eval" else None
        context = current_intake_execution.set(routine_fire)
        private_context = current_routine_start_private.set(True if routine_fire else None)
        try:
            token = await mint_agent_mcp_token(
                session,
                account_id=owner.id,
                tenant_id=tenant.id,
                agent_id=derived,
                label="turn",
                secret=_SECRET,
                now=now,
                ttl_days=120 / 86400,  # pyright: ignore[reportArgumentType]
                chat_execution=True,
                surface="provider_turn",
                platform=None if claim == "held" else tenant.platform,
                channel_id=None if claim == "held" else channel,
                contained_grant=grant,
                contained_id=run_id,
                routine_fire=routine_fire,
                hold=TurnHold(tenant.platform, channel, False) if claim == "held" else None,
                eval_item_id=eval_item_id,
            )
            ordinary_token = await mint_agent_mcp_token(
                session,
                account_id=owner.id,
                tenant_id=tenant.id,
                agent_id=derived,
                label="turn",
                secret=_SECRET,
                now=now,
                ttl_days=120 / 86400,  # pyright: ignore[reportArgumentType]
                chat_execution=True,
                surface="provider_turn",
                platform=None if claim == "held" else tenant.platform,
                channel_id=None if claim == "held" else channel,
                routine_fire=routine_fire,
                hold=TurnHold(tenant.platform, channel, False) if claim == "held" else None,
                eval_item_id=eval_item_id,
            )
        finally:
            current_routine_start_private.reset(private_context)
            current_intake_execution.reset(context)
    if origin_id is not None:
        with execution_origin(origin_id):
            token = await bind_execution_session(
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
                requester_account_id=requester.id if claim == "shared" else None,
            )
            ordinary_token = await bind_execution_session(
                db_session_factory,
                token=ordinary_token,
                secret=_SECRET,
                scope=Scope(
                    tenant_id=str(tenant.id),
                    account_id=str(owner.id),
                    principal_id="turn",
                    authorization_id="turn",
                ),
                agent_id=derived,
                now=now,
                requester_account_id=requester.id if claim == "shared" else None,
            )
    access = await DaimonJWTVerifier(secret=_SECRET, sessionmaker=db_session_factory).verify_token(
        token
    )
    assert access is not None
    ordinary_access = await DaimonJWTVerifier(
        secret=_SECRET, sessionmaker=db_session_factory
    ).verify_token(ordinary_token)
    assert ordinary_access is not None
    for field in (
        "sub",
        "tenant_id",
        "chat_agent_id",
        "chat_session_id",
        "platform_user_id",
        "routine_id",
        "execution_id",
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
    assert record == ("agent_" if agent_id.startswith("agent_") else "local")
    assert (connection_id is not None) is (connector in {"connection", "both"})
    assert bool(source.mcp_servers) is (connector in {"declared", "both"})

    if state == "connection_removed":
        assert connection_id is not None
        async with db_session_factory.begin() as session:
            assert await delete_connection(
                session, tenant_id=tenant.id, connection_id=connection_id
            )
        async with db_session_factory() as session:
            from daimon.core.stores.connections import get_connection

            assert (
                await get_connection(session, tenant_id=tenant.id, connection_id=connection_id)
                is None
            )
    elif state in {"tool_ask", "tool_disabled"}:
        if record == "local" and source.mcp_servers:
            async with db_session_factory.begin() as session:
                row = await session.get(SelfHostedAgentRecord, agent_id)
                assert row is not None
                changed = source.model_copy(
                    update={
                        "mcp_servers": (
                            MCPConnection(
                                name="records",
                                url=source_url,
                                tool_policy={
                                    "get_summary": "ask" if state == "tool_ask" else "deny"
                                },
                            ),
                        )
                    }
                )
                row.spec = changed.model_dump(mode="json")
            async with db_session_factory() as session:
                row = await session.get(SelfHostedAgentRecord, agent_id)
                assert row is not None and row.spec != source.model_dump(mode="json")
        else:
            assert connection_id is not None
            async with db_session_factory.begin() as session:
                await connection_store.note_tools(
                    session,
                    tenant_id=tenant.id,
                    connection_id=connection_id,
                    listed=[connection_store.ToolNote("get_summary", "read", {})],
                )
                assert await connection_store.set_level(
                    session,
                    tenant_id=tenant.id,
                    connection_id=connection_id,
                    name="get_summary",
                    level="ask" if state == "tool_ask" else "none",
                )
            async with db_session_factory() as session:
                listed = await connection_store.list_tools(
                    session, tenant_id=tenant.id, connection_id=connection_id
                )
                assert len(listed) == 1 and listed[0].level == (
                    "ask" if state == "tool_ask" else "none"
                )
    elif state.startswith("isolated_"):
        assert (source.metadata or {})[MA_METADATA_KEY_ISOLATED] == "true"
        value = "on" if state.endswith("_on") else "off"
        async with db_session_factory.begin() as session:
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="connections",
                value=value,
                set_by=None,
                surface="cli",
            )
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("agent", agent_id=agent_id),
                key="agent_connections",
                value=value,
                set_by=None,
                surface="cli",
            )
        async with db_session_factory() as session:
            for target, key in (
                (FeatureTarget("workspace"), "connections"),
                (FeatureTarget("agent", agent_id=agent_id), "agent_connections"),
            ):
                row = await get_feature_value(session, tenant_id=tenant.id, target=target, key=key)
                assert row is not None and row.value == value
    elif state == "tool_now_write":
        settings = settings.model_copy(
            update={
                "tool_safety": ToolSafetyPolicy(
                    enabled=False, effects={"records/get_summary": "write"}
                )
            }
        )
        assert settings.tool_safety.effects["records/get_summary"] == "write"
    assert record != "agent_" or verified.prepared_definition == source.model_dump(mode="json")

    client = no_agents()
    if record == "agent_":
        provider = MARouter()
        saved = ma_agent(id=agent_id, name="bound", tenant_id=tenant.id)
        provider.add_agent(saved)
        provider.add_agent_list(saved)
        client = build_fake_anthropic(provider.dispatch)
    runtime = McpRuntime(
        db_session_factory,
        client,
        settings,
        DeploymentDefault(),
        connections=build_connection_deps(
            sessions=db_session_factory, client=client, fernet=None, settings=settings
        ),
    )
    asking = await live_asker(runtime, identity)
    decision = await decide_contained(
        runtime,
        identity,
        call=ToolCall(tool_use_id="grid", server_name="records", tool_name="get_summary", input={}),
    )
    assert decision is not None
    if kind == "private_job" and claim == "held":
        assert not decision.tools.get("records"), "a held turn cannot borrow its owner's DM reads"
    ordinary = replace(identity, contained_claim=None, contained_grant=None)

    async def visible_connection(auth: AuthIdentity) -> frozenset[str]:
        try:
            found = await look(runtime, auth)
        except ToolError:
            return frozenset()
        return frozenset(
            source.handle
            for source in found.sources
            if source.only is None or "get_summary" in source.only
        )

    ordinary_connection = await visible_connection(ordinary)
    contained_connection = await visible_connection(identity)
    assert contained_connection == ordinary_connection & (
        frozenset({"records"}) if decision.tools.get("records") else frozenset()
    )
    ordinary_asking = await live_asker(runtime, ordinary)
    if asking is None:
        assert ordinary_asking is None or ordinary_asking.origin is None
        assert not decision.tools.get("records")
        return
    assert ordinary_asking is not None and ordinary_asking.turn == asking.turn
    if kind == "watch_report" and asking.origin is None:
        assert ordinary_asking.origin is None and not decision.tools.get("records")
        return
    # The ordinary connection call uses `look`; the declared connector uses its live
    # server reader. Both are narrowed by the kind's live posture at the call.
    connection_live = frozenset[str]()
    try:
        found = await look(runtime, ordinary)
        source_reach = await found.find("records")
        if source_reach.only is None or "get_summary" in source_reach.only:
            connection_live = frozenset({"get_summary"})
    except ToolError:
        pass
    definition = source
    if record == "local":
        async with db_session_factory() as session:
            row = await session.get(SelfHostedAgentRecord, agent_id)
            assert row is not None
            definition = AgentSpec.model_validate(row.spec)
    declared = connectors_of(definition)
    declared_live = frozenset[str]()
    place = asking.turn.place
    toolset = await place_toolset(
        db_session_factory,
        settings,
        FeaturePlace.of(
            tenant.id,
            place.platform,
            place.room_id,
            place.thread_id,
            agent_id=agent_id,
            backend=definition.model.provider,
            routine_id=place.routine_id,
        ),
        BetaManagedAgentsAgent.model_construct(tools=[], metadata=dict(definition.metadata or {})),
    )
    connections_open = (definition.metadata or {}).get(
        MA_METADATA_KEY_ISOLATED
    ) != "true" or toolset.connections
    if (
        connector in {"declared", "both"}
        and "records" in declared
        and kind != "private_job"
        and declared["records"].permission("get_summary") == "auto"
    ):
        declared_live = frozenset({"get_summary"})
    live: frozenset[str] = (
        declared_live
        if connector in {"declared", "both"} and kind != "private_job"
        else connection_live
    )
    if not connections_open:
        live = frozenset[str]()
    if kind == "private_job":
        live &= attached_reads(settings, proven_private_run=asking.turn.place.private_run).get(
            "records", frozenset[str]()
        )
    else:
        from daimon.core.continuity.watch_turn import watch_posture
        from daimon.core.turn.approvals import origin_rule_lookup

        assert asking.origin is not None
        posture = watch_posture(
            settings.tool_safety,
            rules_for=origin_rule_lookup(
                db_session_factory,
                asking.origin,
                dict(verified.definition_urls),
                also_urls=dict(verified.servers),
            ),
        )
        if not (
            await posture.decide(
                ToolCall(
                    tool_use_id="grid", server_name="records", tool_name="get_summary", input={}
                )
            )
        ).allow:
            live = frozenset[str]()
    assert (
        decision.tools.get("records", frozenset()) == live & dict(grant.connector_reads)["records"]
    )
