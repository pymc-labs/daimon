import ast
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from daimon.core._models import AgentToolRuleRecord, Connection, SelfHostedAgentRecord
from daimon.core.agent_record_ids import is_record
from daimon.core.connections.definitions import is_record as live_is_record
from daimon.core.connector_relay import relay_url
from daimon.core.contained_run import (
    KEPT_ELSEWHERE,
    AgentIdentity,
    ContainedClaim,
    ContainedGrant,
    ContainedRun,
    RunIdentity,
    _contains,  # pyright: ignore[reportPrivateUsage]
    _row_allows,  # pyright: ignore[reportPrivateUsage]
    admits,
    authority,
    ceiling,
    contained_tool_policy,
    definition_now,
    parse_contained_claim,
)
from daimon.core.routine_approval import revision_now
from daimon.core.stores import connection_consents
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.connections import create_connection
from daimon.core.stores.routines import get_routine
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall, ToolSafetyPolicy
from daimon.core.turn.approvals import agent_rule_lookup
from daimon.testing.builders import new_routine, new_routine_execution, set_routine_private
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.shared_helpers import door_settings
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def test_grant_digest_covers_every_capability() -> None:
    grant = ContainedGrant(
        kind="private_job",
        daimon_tools=frozenset({"now"}),
        builtins=frozenset(),
        skills=(),
        servers=(("records", "https://example.test/relay/records"),),
        connector_reads=(("records", frozenset({"read"})),),
        definition_urls=(("records", "https://records.example.test/mcp"),),
    )
    binding = RunIdentity(grant.kind, uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), grant.agent_id)
    for changed in (
        replace(binding, kind="another_kind"),
        replace(binding, id=uuid.uuid4()),
        replace(binding, agent_id="another_agent"),
        replace(binding, tenant_id=uuid.uuid4()),
        replace(binding, account_id=uuid.uuid4()),
        replace(binding, platform="discord"),
        replace(binding, channel_id="room-2"),
    ):
        assert grant.digest(binding) != grant.digest(changed)

    assert grant.digest(binding) != ContainedGrant(
        kind="private_job",
        daimon_tools=frozenset({"now", "convert"}),
        builtins=frozenset(),
        skills=(),
        servers=grant.servers,
        connector_reads=grant.connector_reads,
        definition_urls=grant.definition_urls,
    ).digest(binding)

    assert grant.digest(binding) != ContainedGrant(
        kind=grant.kind,
        daimon_tools=grant.daimon_tools,
        builtins=frozenset({"read"}),
        skills=(),
        servers=grant.servers,
        connector_reads=grant.connector_reads,
        definition_urls=grant.definition_urls,
    ).digest(binding)
    assert grant.digest(binding) != ContainedGrant(
        kind=grant.kind,
        daimon_tools=grant.daimon_tools,
        builtins=grant.builtins,
        skills=(("guide", "v1"),),
        servers=grant.servers,
        connector_reads=grant.connector_reads,
        definition_urls=grant.definition_urls,
    ).digest(binding)
    assert grant.digest(binding) != ContainedGrant(
        kind=grant.kind,
        daimon_tools=grant.daimon_tools,
        builtins=grant.builtins,
        skills=(),
        servers=(("records", "https://elsewhere.test/relay/records"),),
        connector_reads=grant.connector_reads,
        definition_urls=grant.definition_urls,
    ).digest(binding)
    assert grant.digest(binding) != ContainedGrant(
        grant.kind,
        grant.daimon_tools,
        grant.builtins,
        grant.skills,
        grant.servers,
        grant.connector_reads,
        "another_agent",
        definition_urls=grant.definition_urls,
    ).digest(binding)
    assert grant.digest(binding) != ContainedGrant(
        grant.kind,
        grant.daimon_tools,
        grant.builtins,
        grant.skills,
        grant.servers,
        grant.connector_reads,
        definition_urls=(("records", "https://different.example.test/mcp"),),
    ).digest(binding)


def test_agent_record_marker_is_the_live_connection_reader() -> None:
    assert live_is_record is is_record
    assert [live_is_record(name) for name in ("agent_one", "sh_agent_one", "dm_agent_one")] == [
        False,
        True,
        True,
    ]


@pytest.mark.parametrize("rule", ["allow", "ask", "deny"])
@pytest.mark.parametrize(
    "site,server,tool,key",
    [
        ("relay", "records", "summary", "records/summary"),
        ("upstream", "records", "summary", "records/summary"),
        ("wildcard", DAIMON_SERVER_NAME, "now", f"{DAIMON_SERVER_NAME}/*"),
        (
            "old_name",
            DAIMON_SERVER_NAME,
            "compute_list_files",
            f"{DAIMON_SERVER_NAME}/fly_list_files",
        ),
    ],
)
async def test_contained_rule_answer_matches_live_bound_lookup(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    site: str,
    server: str,
    tool: str,
    key: str,
    rule: str,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    settings = door_settings("records").model_copy(
        update={"tool_safety": ToolSafetyPolicy(enabled=True, agent_rules=True)}
    )
    own = str(settings.mcp.public_url)
    relay = relay_url(own, "records")
    upstream = "https://records.example.test/mcp"
    url = {"relay": relay, "upstream": upstream, "wildcard": own, "old_name": own}[site]
    db_session.add(
        AgentToolRuleRecord(
            tenant_id=tenant.id,
            agent_id="agent_one",
            space_id=None,
            agent_name="one",
            tool_key=key,
            channel_id=None,
            server_url=url,
            rule=rule,
            scope="chat_and_routines",
            revision=1,
            set_by="admin",
            set_at=datetime.now(UTC),
        )
    )
    await db_session.flush()
    run = RunIdentity(
        "private_job", uuid.uuid4(), tenant.id, account.id, "agent_one", "dm:scope", tenant.platform
    )
    source = ContainedRun(
        run.kind,
        frozenset({"now", "compute_list_files"}),
        frozenset(),
        (),
        (("records", relay),),
        (("records", frozenset({"summary"})),),
        run.agent_id,
        own,
        (("records", upstream),),
    )
    live = agent_rule_lookup(
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=run.agent_id,
        server_urls={DAIMON_SERVER_NAME: own, "records": relay},
        also_urls={DAIMON_SERVER_NAME: own, "records": upstream},
    )
    live_rule = await live(ToolCall(tool_use_id="comparison", server_name=server, tool_name=tool))
    assert await _row_allows(db_session, settings, run, source, server, tool) == (
        live_rule is None or live_rule.rule == "allow"
    )


async def test_definition_now_uses_the_exact_record_id_and_never_falls_back(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    other = await make_tenant(db_session)
    first_provider = AgentIdentity(tenant.id, "agent_abc")
    assert await definition_now(db_session, first_provider) is KEPT_ELSEWHERE
    assert await definition_now(db_session, AgentIdentity(tenant.id, "unknown")) is None
    agent = AgentIdentity(tenant.id, "dm_agent_exact")
    assert await definition_now(db_session, agent) is None
    spec = AgentSpec(name="analyst", model=ModelRef(provider="selfhosted", id="model"))
    row = SelfHostedAgentRecord(
        id=agent.id,
        tenant_id=tenant.id,
        name=spec.name,
        spec=spec.model_dump(mode="json"),
        skill_attachments=[],
        revision=1,
        created_at=datetime.now(UTC),
        updated_at=datetime.now(UTC),
        archived_at=None,
    )
    db_session.add(row)
    await db_session.flush()
    assert await definition_now(db_session, agent) == spec
    assert await definition_now(db_session, AgentIdentity(other.id, agent.id)) is None
    row.name = "another agent"
    assert await definition_now(db_session, agent) is None
    row.name = spec.name
    row.spec = {"unreadable": True}
    assert await definition_now(db_session, agent) is None
    row.spec = spec.model_dump(mode="json")
    row.archived_at = datetime.now(UTC)
    assert await definition_now(db_session, agent) is None


async def test_unknown_run_kind_has_no_authority(db_session: AsyncSession) -> None:
    assert not await authority(
        db_session,
        None,
        RunIdentity("future_step", uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), "agent_abc"),
    )


@pytest.mark.parametrize("record", [False, True], ids=["kept_elsewhere", "local_record"])
async def test_a_watch_read_switched_off_after_preparation_is_refused(
    db_session: AsyncSession,
    record: bool,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    agent_id = "dm_agent_exact" if record else "agent_abc"
    settings = door_settings("records")
    connector_url = str(relay_url(str(settings.mcp.public_url), "records"))
    source_url = "https://records.example.test/mcp"
    if record:
        spec = AgentSpec(
            name="analyst",
            model=ModelRef(provider="selfhosted", id="model"),
            tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
            mcp_servers=(
                MCPConnection(
                    name="records",
                    url=source_url,
                    tool_policy={"allowed_tools": ["get_summary"]},
                ),
            ),
        )
        db_session.add(
            SelfHostedAgentRecord(
                id=agent_id,
                tenant_id=tenant.id,
                name=spec.name,
                spec=spec.model_dump(mode="json"),
                skill_attachments=[],
                revision=1,
                created_at=datetime.now(UTC),
                updated_at=datetime.now(UTC),
                archived_at=None,
            )
        )
    run = RunIdentity("watch_report", uuid.uuid4(), tenant.id, account.id, agent_id)
    source = ContainedRun(
        "watch_report",
        frozenset(),
        frozenset(),
        (),
        (("records", connector_url),),
        (("records", frozenset({"get_summary"})),),
        agent_id,
        definition_urls=(("records", source_url),),
    )
    before = await ceiling(db_session, settings, run, source)
    assert before is not None and _contains(before, "records", "get_summary")
    switched_off = settings.model_copy(
        update={
            "tool_safety": settings.tool_safety.model_copy(
                update={"effects": {"records/get_summary": "write"}}
            )
        }
    )
    after = await ceiling(db_session, switched_off, run, source)
    assert after is not None and not _contains(after, "records", "get_summary")


async def test_a_removed_place_consent_narrows_a_prepared_read(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    settings = door_settings("records")
    relay = str(relay_url(str(settings.mcp.public_url), "records"))
    source_url = "https://records.example.test/mcp"
    connection = await create_connection(
        db_session,
        tenant_id=tenant.id,
        key="records",
        name="Records",
        url=source_url,
        sign_in="signed",
        signed_server="records",
        added_by=account.id,
        preapproved=True,
    )
    run = RunIdentity(
        "watch_report",
        uuid.uuid4(),
        tenant.id,
        account.id,
        "agent_exact",
        "channel-1",
        tenant.platform,
    )
    key = ConsentKey(tenant.id, account.id, run.agent_id, tenant.platform, "channel-1")
    await connection_consents.allow(db_session, key, connection.id)
    source = ContainedRun(
        run.kind,
        frozenset(),
        frozenset(),
        (),
        (("records", relay),),
        (("records", frozenset({"get_summary"})),),
        run.agent_id,
        definition_urls=(("records", source_url),),
    )
    prepared = await ceiling(db_session, settings, run, source)
    assert prepared is not None and prepared.consent_servers == ("records",)
    assert prepared.connection_servers == ("records",)
    target = AgentSpec(
        name="exact",
        model=ModelRef(provider="selfhosted", id="model"),
        mcp_servers=(
            MCPConnection(
                name="records", url=relay, tool_policy={"allowed_tools": ["get_summary"]}
            ),
        ),
    )
    grant = replace(prepared.granted(target), binding=run)
    assert await admits(db_session, settings, grant, "records", "get_summary")
    await connection_consents.end_for_connection(db_session, connection_id=connection.id)
    assert not await admits(db_session, settings, grant, "records", "get_summary")
    await connection_consents.allow(
        db_session,
        replace(key, place_id="channel-2"),
        connection.id,
    )
    assert not await admits(db_session, settings, grant, "records", "get_summary")
    await connection_consents.allow(db_session, key, connection.id)
    assert await admits(db_session, settings, grant, "records", "get_summary")
    await db_session.execute(delete(Connection).where(Connection.id == connection.id))
    assert not await admits(db_session, settings, grant, "records", "get_summary")


async def test_private_authority_rechecks_the_fire_without_its_session_proof(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform=tenant.platform, external_id="42", tenant=tenant, account=account
    )
    routine = await new_routine(
        db_session,
        tenant,
        agent_id="agent_one",
        created_by_user_id="42",
        destination_kind="dm",
    )
    await set_routine_private(db_session, routine.id)
    live = await get_routine(db_session, routine.id, tenant_id=tenant.id)
    assert live is not None
    execution = await new_routine_execution(
        db_session,
        tenant_id=tenant.id,
        routine_id=routine.id,
        revision=await revision_now(db_session, live),
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    run = RunIdentity(
        "private_job", execution, tenant.id, account.id, "agent_one", "dm:private", tenant.platform
    )
    assert await authority(db_session, None, run)
    assert not await authority(db_session, None, replace(run, account_id=uuid.uuid4()))
    assert not await authority(db_session, None, replace(run, channel_id="not-a-dm"))
    await set_routine_private(db_session, routine.id, private=False)
    assert not await authority(db_session, None, run)


def test_policy_applies_to_any_kind() -> None:
    run = ContainedRun(
        kind="future_step",
        daimon_tools=frozenset({"now"}),
        builtins=frozenset(),
        skills=(),
        servers=(),
    )
    assert _contains(run, DAIMON_SERVER_NAME, "now")
    assert not _contains(run, DAIMON_SERVER_NAME, "read_channel")
    grant = ContainedGrant(run.kind, run.daimon_tools, run.builtins, run.skills, (), ())
    assert contained_tool_policy(grant) == {DAIMON_SERVER_NAME: ["now"]}


def test_the_ceiling_can_follow_live_connector_reads() -> None:
    run = ContainedRun(
        kind="private_job",
        daimon_tools=frozenset(),
        builtins=frozenset(),
        skills=(),
        servers=(("records", "https://example.test/relay/records"),),
        connector_reads=(("records", frozenset({"read"})),),
        definition_urls=(("records", "https://records.example.test/mcp"),),
    )
    changed = ContainedRun(
        kind=run.kind,
        daimon_tools=run.daimon_tools,
        builtins=run.builtins,
        skills=run.skills,
        servers=run.servers,
        connector_reads=(("records", frozenset({"new_read"})),),
        definition_urls=run.definition_urls,
    )
    assert not _contains(changed, "records", "read")
    assert _contains(changed, "records", "new_read")


def test_server_without_a_live_read_is_not_sent() -> None:
    run = ContainedRun(
        kind="future_step",
        daimon_tools=frozenset(),
        builtins=frozenset(),
        skills=(),
        servers=(("records", "https://example.test/relay/records"),),
    )
    grant = ContainedGrant(run.kind, run.daimon_tools, run.builtins, run.skills, (), ())
    assert contained_tool_policy(grant) == {}
    assert not _contains(run, "records", "read")


def test_contained_claim_keeps_an_unknown_kind_and_refuses_malformed_shapes() -> None:
    run = ContainedRun("future_step", frozenset({"now"}), frozenset(), (), ())
    grant = ContainedGrant(run.kind, run.daimon_tools, run.builtins, run.skills, run.servers, ())
    claim = ContainedClaim.of(
        grant,
        RunIdentity(grant.kind, uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), grant.agent_id),
    )
    assert parse_contained_claim(claim.as_dict()) == claim
    assert parse_contained_claim({**claim.as_dict(), "other": "value"}) is None
    assert parse_contained_claim({**claim.as_dict(), "digest": "wrong"}) is None


def test_no_production_token_mint_sets_a_contained_claim() -> None:
    packages = Path(__file__).parents[2]
    for path in packages.rglob("*.py"):
        if "tests" in path.parts:
            continue
        source = path.read_text()
        if "mint_agent_mcp_token" not in source:
            continue
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            name = node.func.id if isinstance(node.func, ast.Name) else None
            if name == "mint_agent_mcp_token":
                assert all(
                    keyword.arg not in {"contained_grant", "contained_id"}
                    for keyword in node.keywords
                ), path


def test_live_containment_has_no_provider_client_import() -> None:
    source = Path(__file__).parents[1] / "daimon/core/contained_run.py"
    tree = ast.parse(source.read_text())
    forbidden = ("anthropic", "openai", "google", "mux.drivers")
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            assert node.module is None or not node.module.startswith(forbidden)
        elif isinstance(node, ast.Import):
            assert all(not alias.name.startswith(forbidden) for alias in node.names)


def test_granted_only_removes() -> None:
    from mux.contracts.ids import ModelRef, SkillRef
    from mux.contracts.resources import AgentSpec, MCPConnection

    run = ContainedRun(
        kind="future_step",
        daimon_tools=frozenset({"now", "read_channel"}),
        builtins=frozenset({"search", "code"}),
        skills=(("guide", "v1"), ("other", "v2")),
        servers=(("records", "https://example.test/relay/records"),),
        connector_reads=(("records", frozenset({"read", "write"})),),
        own_url="https://example.test/mcp",
        definition_urls=(("records", "https://records.example.test/mcp"),),
        definition_skills=(("guide", "v1"),),
        consent_servers=("records",),
        connection_servers=("records",),
    )
    target = AgentSpec(
        name="worker",
        model=ModelRef(provider="selfhosted", id="test-model"),
        tools=(
            ToolSpec(name="search", kind="builtin", permission="auto"),
            ToolSpec(name="code", kind="builtin", permission="ask"),
        ),
        skills=(SkillRef(id="guide", version="v1"),),
        mcp_servers=(
            MCPConnection(
                name=DAIMON_SERVER_NAME,
                url="https://example.test/mcp",
                tool_policy={"allowed_tools": ["now", "extra"]},
            ),
            MCPConnection(
                name="records",
                url="https://example.test/relay/records",
                tool_policy={"allowed_tools": ["read", "extra"]},
            ),
        ),
    )
    grant = run.granted(target)
    assert grant.daimon_tools == frozenset({"now"})
    assert grant.builtins == frozenset({"search"})
    assert grant.skills == (("guide", "v1"),)
    assert grant.definition_skills == (("guide", "v1"),)
    assert grant.consent_servers == ("records",)
    assert grant.connection_servers == ("records",)
    assert grant.connector_reads == (("records", frozenset({"read"})),)
    assert contained_tool_policy(grant) == {DAIMON_SERVER_NAME: ["now"], "records": ["read"]}
    assert target.mcp_servers is not None
    changed = target.model_copy(
        update={
            "mcp_servers": (
                target.mcp_servers[0],
                MCPConnection(
                    name="records",
                    url="https://example.test/relay/records",
                    tool_policy={"allowed_tools": ["read", "write"]},
                ),
            )
        }
    )
    assert grant.connector_reads == (("records", frozenset({"read"})),)
    assert run.granted(changed).connector_reads == (("records", frozenset({"read", "write"})),)


def test_grant_digest_includes_reads_and_oversize_refuses() -> None:
    grant = ContainedGrant(
        "future_step",
        frozenset(),
        frozenset(),
        (),
        (("records", "https://example.test/relay/records"),),
        (("records", frozenset({"read"})),),
        definition_urls=(("records", "https://records.example.test/mcp"),),
    )
    binding = RunIdentity(grant.kind, uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), grant.agent_id)
    other = ContainedGrant(
        grant.kind,
        grant.daimon_tools,
        grant.builtins,
        grant.skills,
        grant.servers,
        (("records", frozenset({"other_read"})),),
        definition_urls=grant.definition_urls,
    )
    assert grant.digest(binding) != other.digest(binding)
    assert ContainedGrant.from_record(grant.to_record()) == grant
    assert ContainedGrant.from_record({**grant.to_record(), "extra": True}) is None
    oversized = ContainedGrant(grant.kind, frozenset({"x" * 65536}), frozenset(), (), (), ())
    with pytest.raises(ValueError, match="size limit"):
        oversized.digest(binding)
