"""Contained calls use the same live policy at every MCP entrance."""

from __future__ import annotations

import ast
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import jwt
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.contained_access import (
    admits_claims,
    admits_identity,
    admits_skill_identity,
)
from daimon.core._models import (
    AgentDaimonToolAllowlist,
    ChannelSkill,
    Connection,
    ConnectionApproval,
    McpToken,
    SelfHostedAgentRecord,
)
from daimon.core.config import McpIdentitySettings
from daimon.core.connector_relay import relay_url
from daimon.core.contained_run import (
    ContainedClaim,
    ContainedGrant,
    RunIdentity,
    parse_contained_claim,
    verified_grant,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_agent_mcp_token
from daimon.core.routine_approval import revision_now
from daimon.core.stores.channel_skills import add_channel_skill
from daimon.core.stores.connections import create_connection
from daimon.core.stores.domain import Role
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.stores.routines import get_routine
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.testing.builders import new_routine, new_routine_execution, set_routine_private
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.shared_helpers import door_settings
from mux.contracts.ids import ModelRef, SkillRef
from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
from sqlalchemy import delete, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_SECRET = b"c" * 32
_MCP = Path(__file__).parents[2] / "adapters/mcp/daimon/adapters/mcp"


def test_every_entrance_reaches_the_shared_check() -> None:
    seams = (
        ("middleware/capability_gate.py", "on_call_tool", "admits_identity"),
        ("middleware/capability_gate.py", "on_list_tools", "visible_identity"),
        ("tools/connection_use.py", "call", "admits_identity"),
        ("connector_relay.py", "_handle_message", "admits_claims"),
        ("connector_relay.py", "_session_request", "visible_claims"),
    )
    for path, method, check in seams:
        tree = ast.parse((_MCP / path).read_text())
        functions = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.AsyncFunctionDef) and node.name == method
        ]
        assert len(functions) == 1, (path, method)
        assert any(
            isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == check
            for node in ast.walk(functions[0])
        ), (path, method)

    loader = ast.parse((_MCP / "tools/skill_loading.py").read_text())
    [load] = [
        node
        for node in ast.walk(loader)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "load_skill"
    ]
    assert any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "visible_skills_identity"
        for node in ast.walk(load)
    )


@pytest.mark.parametrize("record", [False, True], ids=["kept_elsewhere", "local_record"])
@pytest.mark.parametrize("kind", ["private_job", "future_step"])
async def test_live_grant_refuses_new_tools_lost_authority_and_narrowed_toolset(
    db_session_factory: async_sessionmaker[AsyncSession], record: bool, kind: str
) -> None:
    sessionmaker = db_session_factory
    settings = door_settings("records")
    [door] = settings.mcp_identity.doors
    declaration = door.model_dump(mode="json")
    declaration["channel_scoped"] = False
    settings = settings.model_copy(
        update={"mcp_identity": McpIdentitySettings.model_validate({"servers": [declaration]})}
    )
    agent_id = "dm_agent_exact" if record else "agent_exact"
    connector_url = str(relay_url(str(settings.mcp.public_url), "records"))
    source_url = "https://records.example.test/mcp"
    now = datetime.now(UTC)
    async with sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=tenant.platform, external_id="42", tenant=tenant, account=account
        )
        connector_owner = await make_account(session, tenant=tenant)
        routine = await new_routine(
            session,
            tenant,
            agent_id=agent_id,
            created_by_user_id="42",
            destination_kind="dm",
        )
        await set_routine_private(session, routine.id)
        live = await get_routine(session, routine.id, tenant_id=tenant.id)
        assert live is not None
        execution = await new_routine_execution(
            session,
            tenant_id=tenant.id,
            routine_id=routine.id,
            revision=await revision_now(session, live),
            expires_at=now + timedelta(minutes=5),
        )
        if record:
            spec = AgentSpec(
                name="exact",
                model=ModelRef(provider="selfhosted", id="model"),
                tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
                mcp_servers=(
                    MCPConnection(
                        name="records",
                        url=source_url,
                        tool_policy={"allowed_tools": ["summary"]},
                    ),
                ),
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
        derived = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id)
        connection = await create_connection(
            session,
            tenant_id=tenant.id,
            key="records",
            name="Records",
            url=source_url,
            sign_in="signed",
            signed_server="records",
            added_by=connector_owner.id,
            preapproved=False,
        )
        session.add(
            ConnectionApproval(
                connection_id=connection.id,
                account_id=account.id,
                tenant_id=tenant.id,
                approved_at=now,
            )
        )
        grant = ContainedGrant(
            kind,
            frozenset({"now"}),
            frozenset(),
            (),
            (("records", connector_url),),
            (("records", frozenset({"summary"})),),
            agent_id,
            str(settings.mcp.public_url),
            (("records", source_url),),
        )
        token = await mint_agent_mcp_token(
            session,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=derived,
            label="turn",
            secret=_SECRET,
            now=now,
            ttl_days=120 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True,
            surface="provider_turn",
            platform=tenant.platform,
            channel_id="dm:contained-run",
            contained_grant=grant,
            contained_id=execution,
        )
    claims = jwt.decode(token, _SECRET, algorithms=["HS256"])
    claim = ContainedClaim.of(
        grant,
        RunIdentity(
            kind, execution, tenant.id, account.id, agent_id, "dm:contained-run", tenant.platform
        ),
    )
    async with sessionmaker() as session:
        row = await get_mcp_token(session, jti=uuid.UUID(claims["jti"]))
        assert row is not None
        bound = verified_grant(claim, row)
        assert bound is not None
    identity = AuthIdentity(
        account_id=account.id,
        tenant_id=tenant.id,
        role=Role.USER,
        contained_claim=claim,
        contained_grant=bound,
    )
    if kind == "future_step":
        assert not await admits_identity(
            sessionmaker, settings, identity, server=DAIMON_SERVER_NAME, tool="now"
        )
        assert not await admits_claims(
            sessionmaker, settings, claims, server="records", tool="summary"
        )
        return
    assert await admits_identity(
        sessionmaker, settings, identity, server=DAIMON_SERVER_NAME, tool="now"
    )
    assert await admits_claims(
        sessionmaker, settings, claims, server=DAIMON_SERVER_NAME, tool="now"
    )
    assert await admits_identity(sessionmaker, settings, identity, server="records", tool="summary")
    async with sessionmaker.begin() as session:
        await session.execute(
            delete(ConnectionApproval).where(
                ConnectionApproval.connection_id == connection.id,
                ConnectionApproval.account_id == account.id,
            )
        )
    assert not await admits_identity(
        sessionmaker, settings, identity, server="records", tool="summary"
    )
    async with sessionmaker.begin() as session:
        session.add(
            ConnectionApproval(
                connection_id=connection.id,
                account_id=account.id,
                tenant_id=tenant.id,
                approved_at=now,
            )
        )
        row = await session.get(Connection, connection.id)
        assert row is not None
        row.url = "https://different.example.test/mcp"
    assert not await admits_identity(
        sessionmaker, settings, identity, server="records", tool="summary"
    )
    async with sessionmaker.begin() as session:
        row = await session.get(Connection, connection.id)
        assert row is not None
        row.url = source_url
    assert not await admits_identity(
        sessionmaker, settings, identity, server="records", tool="write"
    )
    assert not await admits_identity(
        sessionmaker, settings, identity, server=DAIMON_SERVER_NAME, tool="convert"
    )
    async with sessionmaker.begin() as session:
        row = await session.get(McpToken, uuid.UUID(claims["jti"]))
        assert row is not None
        row.revoked_at = now
    assert not await admits_claims(
        sessionmaker, settings, claims, server=DAIMON_SERVER_NAME, tool="now"
    )
    async with sessionmaker.begin() as session:
        row = await session.get(McpToken, uuid.UUID(claims["jti"]))
        assert row is not None
        row.revoked_at = None
    async with sessionmaker.begin() as session:
        session.add(AgentDaimonToolAllowlist(tenant_id=tenant.id, agent_id=derived, tool_names=[]))
    assert not await admits_identity(
        sessionmaker, settings, identity, server=DAIMON_SERVER_NAME, tool="now"
    )
    async with sessionmaker.begin() as session:
        await set_routine_private(session, routine.id, private=False)
    assert not await admits_claims(
        sessionmaker, settings, claims, server=DAIMON_SERVER_NAME, tool="now"
    )
    async with sessionmaker.begin() as session:
        await set_routine_private(session, routine.id)
        await session.execute(
            delete(AgentDaimonToolAllowlist).where(
                AgentDaimonToolAllowlist.tenant_id == tenant.id,
                AgentDaimonToolAllowlist.agent_id == derived,
            )
        )
        if record:
            local = await session.get(SelfHostedAgentRecord, agent_id)
            assert local is not None
            local.spec = {**local.spec, "metadata": {"daimon_isolated": "true"}}
    assert await admits_identity(
        sessionmaker, settings, identity, server=DAIMON_SERVER_NAME, tool="now"
    ) is (not record)
    switched_off = settings.model_copy(
        update={
            "tool_safety": settings.tool_safety.model_copy(
                update={"enabled": True, "denied": ("records/summary",)}
            )
        }
    )
    assert not await admits_identity(
        sessionmaker, switched_off, identity, server="records", tool="summary"
    )
    async with sessionmaker.begin() as session:
        row = await session.get(Connection, connection.id)
        assert row is not None
        row.withdrawn = True
    assert not await admits_identity(
        sessionmaker, settings, identity, server="records", tool="summary"
    )
    async with sessionmaker.begin() as session:
        row = await session.get(Connection, connection.id)
        assert row is not None
        row.withdrawn = False
        if record:
            local = await session.get(SelfHostedAgentRecord, agent_id)
            assert local is not None
            local.spec = {**local.spec, "mcp_servers": []}
    assert await admits_identity(
        sessionmaker, settings, identity, server="records", tool="summary"
    ) is (not record)
    if record:
        async with sessionmaker.begin() as session:
            await session.execute(
                delete(SelfHostedAgentRecord).where(SelfHostedAgentRecord.id == agent_id)
            )
        assert not await admits_identity(
            sessionmaker, settings, identity, server=DAIMON_SERVER_NAME, tool="now"
        )

    other = ContainedGrant(
        grant.kind,
        frozenset({"convert"}),
        frozenset(),
        (),
        grant.servers,
        grant.connector_reads,
        agent_id,
        grant.own_url,
        grant.definition_urls,
    )
    async with sessionmaker.begin() as session:
        await session.execute(
            update(McpToken)
            .where(McpToken.jti == uuid.UUID(claims["jti"]))
            .values(contained=other.to_record())
        )
    assert not await admits_claims(
        sessionmaker, settings, claims, server=DAIMON_SERVER_NAME, tool="now"
    )
    async with sessionmaker.begin() as session:
        await session.execute(
            update(McpToken).where(McpToken.jti == uuid.UUID(claims["jti"])).values(contained=None)
        )
    assert not await admits_claims(
        sessionmaker, settings, claims, server=DAIMON_SERVER_NAME, tool="now"
    )


@pytest.mark.parametrize("record", [False, True], ids=["kept_elsewhere", "local_record"])
@pytest.mark.parametrize("agent_pin", [False, True], ids=["channel_pin", "agent_pin"])
async def test_skill_load_needs_a_frozen_pin_still_held_at_its_place(
    db_session_factory: async_sessionmaker[AsyncSession], record: bool, agent_pin: bool
) -> None:
    settings = door_settings("records")
    agent_id = "dm_agent_pins" if record else "agent_pins"
    channel_id = "dm:pinned-scope"
    now = datetime.now(UTC)
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=tenant.platform, external_id="42", tenant=tenant, account=account
        )
        routine = await new_routine(
            session,
            tenant,
            agent_id=agent_id,
            created_by_user_id="42",
            destination_kind="dm",
        )
        await set_routine_private(session, routine.id)
        live = await get_routine(session, routine.id, tenant_id=tenant.id)
        assert live is not None
        execution = await new_routine_execution(
            session,
            tenant_id=tenant.id,
            routine_id=routine.id,
            revision=await revision_now(session, live),
            expires_at=now + timedelta(minutes=5),
        )
        if record:
            spec = AgentSpec(
                name="pins",
                model=ModelRef(provider="selfhosted", id="model"),
                skills=(SkillRef(id="guide", version="v1"),) if agent_pin else (),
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
        if not agent_pin:
            await add_channel_skill(
                session,
                tenant_id=tenant.id,
                platform=tenant.platform,
                channel_id=channel_id,
                skill_id="guide",
                version="v1",
                name="Guide",
                owner_agent_name=None,
                actor_account_id=account.id,
            )
        grant = ContainedGrant(
            "private_job",
            frozenset({"load_skill"}),
            frozenset(),
            (("guide", "v1"),),
            (),
            (),
            agent_id,
            str(settings.mcp.public_url),
            definition_skills=(("guide", "v1"),) if agent_pin else (),
        )
        token = await mint_agent_mcp_token(
            session,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id),
            label="turn",
            secret=_SECRET,
            now=now,
            ttl_days=120 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True,
            surface="provider_turn",
            platform=tenant.platform,
            channel_id=channel_id,
            contained_grant=grant,
            contained_id=execution,
        )
    claims = jwt.decode(token, _SECRET, algorithms=["HS256"])
    claim = parse_contained_claim(claims["daimon_contained"])
    assert claim is not None
    async with db_session_factory() as session:
        row = await get_mcp_token(session, jti=uuid.UUID(claims["jti"]))
        assert row is not None
        bound = verified_grant(claim, row)
        assert bound is not None
    identity = AuthIdentity(
        account_id=account.id,
        tenant_id=tenant.id,
        role=Role.USER,
        contained_claim=claim,
        contained_grant=bound,
    )
    assert await admits_skill_identity(
        db_session_factory, settings, identity, skill_id="guide", version="v1"
    )
    assert not await admits_skill_identity(
        db_session_factory, settings, identity, skill_id="new", version="v1"
    )
    async with db_session_factory.begin() as session:
        if agent_pin and record:
            local = await session.get(SelfHostedAgentRecord, agent_id)
            assert local is not None
            local.spec = {**local.spec, "skills": []}
        elif not agent_pin:
            await session.execute(
                delete(ChannelSkill).where(
                    ChannelSkill.tenant_id == tenant.id,
                    ChannelSkill.platform == tenant.platform,
                    ChannelSkill.channel_id == channel_id,
                    ChannelSkill.skill_id == "guide",
                )
            )
            await add_channel_skill(
                session,
                tenant_id=tenant.id,
                platform=tenant.platform,
                channel_id=channel_id,
                skill_id="new",
                version="v1",
                name="New",
                owner_agent_name=None,
                actor_account_id=account.id,
            )
    assert await admits_skill_identity(
        db_session_factory, settings, identity, skill_id="guide", version="v1"
    ) is (agent_pin and not record)
    assert not await admits_skill_identity(
        db_session_factory, settings, identity, skill_id="new", version="v1"
    )
