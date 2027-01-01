import ast
import uuid
from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import pytest
from daimon.core._models import (
    SelfHostedAgentRecord,
    TaskContinuation,
    Watch,
    WatchFiring,
)
from daimon.core.agent_record_ids import is_record
from daimon.core.config import McpIdentitySettings
from daimon.core.contained_run import (
    KEPT_ELSEWHERE,
    AgentIdentity,
    ContainedClaim,
    ContainedGrant,
    ContainedRun,
    KindRules,
    RunIdentity,
    authority,
    contained_tool_policy,
    definition_now,
    kind_rules,
    parse_contained_claim,
)
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.mcp_identity import relay_url
from daimon.core.routine_approval import revision_now
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.signed_server_access import dialled_servers
from daimon.core.stores.domain import Role
from daimon.core.stores.routines import get_routine
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import create_origin
from daimon.core.stores.watches import set_watch_control
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.testing.builders import new_routine, new_routine_execution, set_routine_private
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.shared_helpers import door_settings
from daimon.testing.watch_fixtures import install_poll_ports
from mux.contracts.ids import ModelRef
from mux.contracts.resources import Agent, AgentSpec, MCPConnection, ToolSpec
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_READS = ("records", frozenset({"read"}))
_URL = ("records", "https://records.example.test/mcp")
_RELAYED = ("records", "https://example.test/relay/records")


@pytest.mark.parametrize("policy", [ContainedRun, ContainedGrant])
@pytest.mark.parametrize(
    "servers,connections,reads,urls,accepted",
    [
        ((), (), (), (), True),
        ((_RELAYED,), (), (_READS,), (_URL,), True),
        ((), ("records",), (_READS,), (_URL,), True),
        ((_RELAYED,), ("records",), (_READS,), (_URL,), True),
        ((_RELAYED,), (), (), (_URL,), False),
        ((), ("records",), (), (_URL,), False),
        ((), (), (_READS,), (_URL,), False),
        ((), (), (_READS,), (), False),
        ((_RELAYED,), (), (_READS,), (), False),
        ((), (), (), (_URL,), False),
        ((_RELAYED, _RELAYED), (), (_READS,), (_URL,), False),
        ((_RELAYED,), (), (_READS, _READS), (_URL,), False),
        ((), ((DAIMON_SERVER_NAME),), ((DAIMON_SERVER_NAME, _READS[1]),),
         ((DAIMON_SERVER_NAME, _URL[1]),), False),
    ],
    ids=[
        "nothing", "server", "connection", "both", "server_without_reads",
        "connection_without_reads", "reads_without_server", "reads_alone", "server_without_url",
        "url_alone", "server_twice", "reads_twice", "daimons_own",
    ],
)  # fmt: skip
def test_the_servers_named_are_the_servers_read(
    policy: type[ContainedRun] | type[ContainedGrant],
    servers: tuple[tuple[str, str], ...],
    connections: tuple[str, ...],
    reads: tuple[tuple[str, frozenset[str]], ...],
    urls: tuple[tuple[str, str], ...],
    accepted: bool,
) -> None:
    def build() -> ContainedRun | ContainedGrant:
        return policy(
            "watch_report", frozenset(), frozenset(), (), servers, reads,
            definition_urls=urls, connection_servers=connections,
        )  # fmt: skip

    if accepted:
        assert build().connector_reads == reads
    else:
        with pytest.raises(ValueError, match=f"invalid {policy.__name__}"):
            build()


# Where production builds either type. Each goes through the class, so through its check.
_BUILDS = {
    ("core/contained_run.py", "granted", "ContainedGrant"),
    ("core/contained_run.py", "from_record", "cls"),
    ("core/contained_run.py", "verified_grant", "replace(grant)"),
    ("core/private_run.py", "private_run_policy", "ContainedRun"),
}


def _builds(name: str, tree: ast.Module) -> set[tuple[str, str, str]]:
    types = {"ContainedRun", "ContainedGrant"}
    found: set[tuple[str, str, str]] = set()
    for owner in ast.walk(tree):
        if isinstance(owner, ast.ClassDef):
            assert not types & {ast.unparse(base).split(".")[-1] for base in owner.bases}, name
        if not isinstance(owner, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        for node in ast.walk(owner):
            if not isinstance(node, ast.Call):
                continue
            callee = ast.unparse(node.func).split(".")[-1]
            # Each of these would make or change one without its check.
            assert callee not in {"__new__", "__setattr__"}, (name, owner.name)
            if callee in types or callee == "cls" and owner.name == "from_record":
                found.add((name, owner.name, callee))
            elif callee == "replace" and name == "core/contained_run.py":
                found.add((name, owner.name, f"replace({ast.unparse(node.args[0])})"))
    return found


def test_every_policy_is_built_through_the_one_check() -> None:
    packages = Path(__file__).parents[2]
    found: set[tuple[str, str, str]] = set()
    for path in packages.rglob("*.py"):
        if "tests" in path.parts:
            continue
        source = path.read_text()
        if "ContainedRun" in source or "ContainedGrant" in source:
            found |= _builds("/".join(path.parts[-2:]), ast.parse(source))
    assert found == _BUILDS
    own = ast.parse((packages / "core/daimon/core/contained_run.py").read_text())
    checks = {
        node.name: ast.unparse(part.body[-1])
        for node in own.body
        if isinstance(node, ast.ClassDef)
        for part in node.body
        if isinstance(part, ast.FunctionDef) and part.name == "__post_init__"
    }
    assert checks == {
        "ContainedRun": "_check_servers(self)",
        "ContainedGrant": "_check_servers(self)",
    }


@pytest.mark.parametrize(
    "listed,served",
    [
        ("asked", True),
        ("00000000-0000-0000-0000-000000000007", True),
        ("analyst", False),
        ("reader", False),
        ("another", False),
    ],
)
async def test_a_signed_server_knows_the_agent_by_its_turns_name_or_its_id(
    listed: str, served: bool
) -> None:
    """Not by its definition's name or its configured one: the relay asks by the turn's."""
    server = {
        "name": "records", "url": "https://records.example.test/mcp",
        "issuer": "example", "audience": "records", "agents": [listed],
    }  # fmt: skip
    settings = door_settings("records").model_copy(
        update={"mcp_identity": McpIdentitySettings.model_validate({"servers": [server]})}
    )
    spec = AgentSpec(
        name="analyst",
        model=ModelRef(provider="anthropic", id="model"),
        mcp_servers=(MCPConnection(name="own", url=relay_url("https://x/mcp", "records")),),
        tools=(ToolSpec(name="own", kind="mcp_toolset", permission="auto"),),
        metadata={MA_METADATA_KEY_NAME: "reader"},
    )
    found = await dialled_servers(
        cast(Any, None), None, settings, spec, tenant_id=uuid.uuid4(), workspace="discord:1",
        agent_id=uuid.UUID(int=7), agent_name="asked", thread_id="4242",
        public_url="https://x/mcp",
    )  # fmt: skip
    assert found == ({"own"} if served else set())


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


def test_a_record_of_daimons_own_is_known_by_its_id() -> None:
    assert [is_record(name) for name in ("agent_one", "sh_agent_one", "dm_agent_one")] == [
        False,
        True,
        True,
    ]


async def test_definition_now_uses_the_exact_record_id_and_never_falls_back(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as session:
        tenant, other = await make_tenant(session), await make_tenant(session)
    agent = AgentIdentity(tenant.id, "dm_agent_exact")
    spec = AgentSpec(name="analyst", model=ModelRef(provider="selfhosted", id="model"))

    async def read(one: AgentIdentity) -> object:
        found = await definition_now(db_session_factory, one)
        return found.spec if isinstance(found, Agent) else found

    async def save(**fields: object) -> None:
        now = datetime.now(UTC)
        row: dict[str, object] = {
            "id": agent.id,
            "tenant_id": tenant.id,
            "name": spec.name,
            "spec": spec.model_dump(mode="json"),
            "skill_attachments": [],
            "revision": 1,
            "created_at": now,
            "updated_at": now,
            "archived_at": None,
        }
        async with db_session_factory.begin() as session:
            await session.merge(SelfHostedAgentRecord(**(row | fields)))

    assert await read(AgentIdentity(tenant.id, "agent_abc")) is KEPT_ELSEWHERE
    assert await read(AgentIdentity(tenant.id, "unknown")) is None
    assert await read(agent) is None
    await save()
    assert await read(agent) == spec
    assert await read(AgentIdentity(tenant.id, spec.name)) is None
    assert await read(AgentIdentity(other.id, agent.id)) is None
    await save(spec={"unreadable": True})
    assert await read(agent) is None
    await save(archived_at=datetime.now(UTC))
    assert await read(agent) is None


async def test_unknown_run_kind_has_no_authority(db_session: AsyncSession) -> None:
    assert not await authority(
        db_session,
        None,
        RunIdentity("future_step", uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), "agent_abc"),
    )


WATCH_SESSION = "origin-grant"


async def watch_run(
    db_session: AsyncSession, delivery: str, *, right_place: bool = True
) -> RunIdentity:
    """A live watch report's run, delivered in the chat session `WATCH_SESSION`."""
    now = datetime.now(UTC)
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform=tenant.platform, external_id="42", tenant=tenant, account=account
    )
    await install_poll_ports(db_session)
    await set_watch_control(db_session, scope="global", enabled=True)
    key = uuid.uuid4()
    made_in = "dm:source" if delivery == "dm" else "4242"
    parent = "dm:source" if delivery == "dm" else "4241"
    expected_place = (
        f"dm:{key}" if delivery == "dm" else "9001" if delivery == "new_thread" else made_in
    )
    actual_place = expected_place if right_place else "dm:another-scope"
    native_session_id = "sess-bound" if delivery == "thread" else "sess-new"
    watch = Watch(
        tenant_id=tenant.id,
        owner_account_id=account.id,
        owner_external_id="42",
        platform=tenant.platform,
        parent_channel_id=parent,
        thread_id=made_in,
        agent_id="agent_bound",
        agent_name="bound",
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
    db_session.add(watch)
    await db_session.flush()
    wake = TaskContinuation(
        tenant_id=tenant.id,
        attended=False,
        platform=tenant.platform,
        parent_channel_id=parent,
        thread_id="9001" if delivery == "new_thread" else made_in,
        requester_account_id=account.id,
        requester_external_user_id="42",
        target_ma_agent_id="agent_bound",
        target_name="bound",
        requested_work=None,
        reason="watch_fired" if delivery == "thread" else "watch_report",
        idempotency_key=key,
    )
    db_session.add(wake)
    await db_session.flush()
    db_session.add(
        WatchFiring(
            wake_key=key,
            watch_id=watch.id,
            revision=1,
            generation=0,
            events=[],
            omitted=0,
            delivery_thread_id="9001" if delivery == "new_thread" else None,
            delivery_session_id=native_session_id if delivery == "dm" else None,
        )
    )
    await db_session.flush()
    if delivery == "thread" and not right_place:
        await create_thread_session(
            db_session,
            tenant_id=tenant.id,
            platform=tenant.platform,
            thread_id=made_in,
            account_id=account.id,
            ma_session_id=native_session_id,
            ma_agent_id="agent_bound",
            channel_id=parent,
        )
    live_parent = actual_place if delivery == "dm" else parent
    snapshot = SessionSnapshot(
        ma_agent_id="agent_bound",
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
        chat_session_id=WATCH_SESSION,
    )
    await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform=tenant.platform,
        thread_id=actual_place,
        account_id=account.id,
        ma_session_id=native_session_id,
        ma_agent_id="agent_bound",
        channel_id=live_parent,
        effective_config=snapshot,
    )
    await create_origin(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform=tenant.platform,
        parent_channel_id=live_parent,
        thread_id=actual_place,
        responder_ma_agent_id="agent_bound",
        responder_name="bound",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        expires_at=now + timedelta(minutes=5),
        now=now,
        sender_foreign=False,
        shared_channel=False,
        attended=False,
        chat_session_id=WATCH_SESSION,
    )
    await db_session.flush()
    return RunIdentity(
        "watch_report", wake.id, tenant.id, account.id, "agent_bound", actual_place, tenant.platform
    )


@pytest.mark.parametrize("delivery", ["dm", "new_thread", "thread"])
@pytest.mark.parametrize("right_place", [False, True], ids=["same_owner_other_place", "run_place"])
async def test_watch_authority_binds_each_delivery_place(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, delivery: str, right_place: bool
) -> None:
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    run = await watch_run(db_session, delivery, right_place=right_place)
    assert (
        await authority(db_session, door_settings("records"), run, session_id=WATCH_SESSION)
        is right_place
    )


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
    assert await authority(db_session, None, replace(run, channel_id="dm:another-scope"))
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
    grant = ContainedGrant(run.kind, run.daimon_tools, run.builtins, run.skills, (), ())
    assert contained_tool_policy(grant) == {DAIMON_SERVER_NAME: ["now"]}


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


def test_only_a_turns_own_credential_sets_a_contained_claim() -> None:
    packages = Path(__file__).parents[2]
    sites: list[tuple[str, set[str | None]]] = []
    for path in packages.rglob("*.py"):
        if "tests" in path.parts:
            continue
        source = path.read_text()
        if "mint_agent_mcp_token" not in source:
            continue
        for node in ast.walk(ast.parse(source)):
            if not isinstance(node, ast.Call):
                continue
            name = node.func.id if isinstance(node.func, ast.Name) else None
            passed = {k.arg for k in node.keywords} & {"contained_grant", "contained_id"}
            if name == "mint_agent_mcp_token" and passed:
                sites.append((path.relative_to(packages).as_posix(), passed))
    assert sites == [("core/daimon/core/turn/template_mcp.py", {"contained_grant", "contained_id"})]


def test_one_helper_each_says_what_is_outside_a_grant_and_whether_a_run_may_act() -> None:
    """The turn's credential, for the server's list, and the route, for a call, ask the same
    helpers. The request check alone wants the whole grant: that list is our own."""
    packages = Path(__file__).parents[2]
    uses = {
        (path.relative_to(packages).as_posix(), function.name, name)
        for path in packages.rglob("*.py")
        if "tests" not in path.parts and "contained_run" in (source := path.read_text())
        for function in ast.walk(ast.parse(source))
        if isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef)
        for node in ast.walk(function)
        if isinstance(node, ast.Call)
        and (name := getattr(node.func, "id", None))
        in {"outside_grant", "contained_tool_policy", "authority", "authority_or_unread"}
    }
    assert uses == {
        ("core/daimon/core/contained_run.py", "outside_grant", "contained_tool_policy"),
        ("core/daimon/core/contained_run.py", "admits", "outside_grant"),
        ("core/daimon/core/turn/template_mcp.py", "_give", "outside_grant"),
        ("core/daimon/core/turn/contained_dispatch.py", "_tools", "contained_tool_policy"),
        (
            "core/daimon/core/turn/gemini_prepare.py",
            "_prepare_gemini_turn",
            "contained_tool_policy",
        ),
        ("core/daimon/core/turn/template_mcp.py", "_give", "authority"),
        ("core/daimon/core/turn/contained_dispatch.py", "_deciding", "authority"),
        ("core/daimon/core/contained_run.py", "authority", "authority_or_unread"),
        # The server alone tells a read that failed from a no.
        (
            "adapters/mcp/daimon/adapters/mcp/contained_access.py",
            "decide_contained",
            "authority_or_unread",
        ),
        ("core/daimon/core/mcp_auth.py", "mint_agent_mcp_token", "contained_tool_policy"),
    }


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
    from mux.contracts.resources import AgentSpec

    run = ContainedRun(
        kind="future_step",
        daimon_tools=frozenset({"now", "read_channel"}),
        builtins=frozenset({"search", "code"}),
        skills=(("guide", "v1"), ("other", "v2")),
        servers=(("records", "https://example.test/relay/records"),),
        connector_reads=(("records", frozenset({"read", "write"})),),
        own_url="https://example.test/mcp",
        definition_urls=(("records", "https://records.example.test/mcp"),),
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
    # No `use_tool`, so no way to the workspace connection of the same server.
    assert grant.connection_servers == ()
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


@pytest.mark.parametrize(
    "held,offered,reads,connections",
    [
        (True, True, (("records", frozenset({"read"})),), ("records",)),
        (True, False, (), ()),
        (False, True, (), ()),
    ],
    ids=["granted_and_offered", "not_offered", "not_granted"],
)
def test_a_workspace_connection_is_kept_only_with_use_tool(
    held: bool,
    offered: bool,
    reads: tuple[tuple[str, frozenset[str]], ...],
    connections: tuple[str, ...],
) -> None:
    run = ContainedRun(
        kind="future_step",
        daimon_tools=frozenset({"now", "use_tool"}) if held else frozenset({"now"}),
        builtins=frozenset(),
        skills=(),
        servers=(),
        connector_reads=(("records", frozenset({"read"})),),
        own_url="https://example.test/mcp",
        definition_urls=(("records", "https://records.example.test/mcp"),),
        connection_servers=("records",),
    )
    grant = run.granted(
        AgentSpec(
            name="worker",
            model=ModelRef(provider="selfhosted", id="test-model"),
            mcp_servers=(
                MCPConnection(
                    name=DAIMON_SERVER_NAME,
                    url="https://example.test/mcp",
                    tool_policy={"allowed_tools": ["now", "use_tool"] if offered else ["now"]},
                ),
            ),
        )
    )
    assert grant.servers == ()
    assert grant.connector_reads == reads
    assert grant.connection_servers == connections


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


def test_each_registered_kind_has_its_rules_and_any_other_has_none() -> None:
    assert {kind: kind_rules(kind) for kind in ("private_job", "watch_report", "nope")} == {
        "private_job": KindRules(stand_in=True, continued=True, dispatched=True),
        "watch_report": KindRules(stand_in=True, continued=True, dispatched=False),
        "nope": None,
    }


def _uses(expression: str) -> list[tuple[str, str]]:
    """Each product function that reads `expression`, a name or an attribute of one."""
    packages, uses = Path(__file__).parents[2], list[tuple[str, str]]()

    def visit(node: ast.AST, path: str, function: str) -> None:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            function = node.name
        if isinstance(node, ast.Name | ast.Attribute) and ast.unparse(node) == expression:
            uses.append((path, function))
        for child in ast.iter_child_nodes(node):
            visit(child, path, function)

    for path in sorted(packages.rglob("*.py")):
        relative = path.relative_to(packages)
        if "tests" in relative.parts or relative.parts[0] == "mux":
            continue
        source = path.read_text()
        if expression in source:
            visit(ast.parse(source), relative.as_posix(), "")
    return uses


def test_one_helper_keeps_every_other_turn_out_of_a_contained_conversation() -> None:
    """A provider's turn is prepared in one place; each provider reads its slot through one
    helper, which leaves a run's session; a released session is read in one place. All read
    the one mark that the run's binding carries."""
    turn = "core/daimon/core/turn/"
    expected = {
        "contained_sessions.get": [
            (turn + "contained_dispatch.py", "owns"),
            (turn + "contained_dispatch.py", "_deciding"),
        ],
        # Written with the session, then read wherever another turn could go on from it.
        "CONTAINED_REF": [
            (turn + "carry_over.py", "thread_predecessor"),
            (turn + "gemini_prepare.py", "created"),
            (turn + "prepare.py", "with_recorded"),
            (turn + "replace_binding.py", "turn_binding"),
        ],
        "turn_binding": [
            (turn + "gemini_prepare.py", "_prepare_gemini_turn"),
            (turn + "openai_host.py", "_prepare_with_runtime"),
            (turn + "selfhosted_host.py", "_prepare_selfhosted"),
        ],
        "previous_refs": [(turn + "carry_over.py", "thread_predecessor")],
        "hosted.prepare": [(turn + "prepare.py", "bind_session_impl")],
        "prepare_gemini_turn": [(turn + "gemini_deployment.py", "")],
    }
    assert {name: _uses(name) for name in expected} == expected


# Each other read of a slot's binding under `turn/`, once per call, and why it may stand.
SLOT_READS = {
    # The helper itself.
    ("replace_binding.py", "turn_binding"): (1, "the one read"),
    # Read the mark themselves.
    ("prepare.py", "with_recorded"): (1, "takes no settings from a marked one"),
    ("carry_over.py", "thread_predecessor"): (1, "carries nothing from a marked one"),
    # Compare with a binding or session the turn already holds; never go on from what they read.
    ("replace_binding.py", "adopt_space_binding"): (1, "equal to the one held, under the lease"),
    ("replace_binding.py", "replace_binding"): (1, "the generation held, under the lease"),
    ("persistence.py", "_check_binding"): (1, "equal to the turn's"),
    ("binding.py", "prepared_persistence"): (4, "names the prepared session, or gives an era"),
    ("gemini_prepare.py", "_prepare_gemini_turn"): (2, "an era; the winner equal to its own"),
    ("openai_host.py", "_create"): (2, "an era; the generation held, under the lease"),
    ("openai_host.py", "_prepare_with_runtime"): (1, "an era"),
    ("openai_late_usage.py", "reread_turn"): (1, "names the session whose usage is read"),
    ("selfhosted_deployment.py", "replay_binding"): (1, "names the session replayed"),
    # Run at admission, before the slot is left, and take no session, words or settings.
    ("admission.py", "read_retained"): (2, "the provider and model revision"),
    ("admission.py", "_selfhosted_in_place"): (1, "a self-hosted binding's generation"),
}


def test_a_turn_reads_its_slot_through_one_helper() -> None:
    """So a session that a contained run made there meanwhile is never gone on from."""
    reads = Counter[tuple[str, str]]()

    def visit(node: ast.AST, path: str, function: str) -> None:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            function = node.name
        if (isinstance(node, ast.Attribute) and node.attr == "get_binding") or (
            isinstance(node, ast.Name) and node.id == "get_binding"
        ):
            reads[path, function] += 1
        for child in ast.iter_child_nodes(node):
            visit(child, path, function)

    turn = Path(__file__).parents[1] / "daimon/core/turn"
    for path in sorted(turn.rglob("*.py")):
        visit(ast.parse(path.read_text()), path.relative_to(turn).as_posix(), "")
    assert reads == {place: count for place, (count, _) in SLOT_READS.items()}


# Places that set a field of the same name on something else, each with its number of hits.
NOT_AN_ADMISSION = {
    # A workflow step's own `contained`, which says how the step is held.
    ("core/daimon/core/workflows/spec.py", "as_declared"): 1,
}


def _activations(source: str) -> list[tuple[int, str]]:
    """The lines that could give an admission a contained run, with their function: its
    constructor, a copy of it, an assignment, or a copy's `update` mapping. A name that only
    looks alike counts too."""
    names, lines, functions = {"contained", "contained_identity"}, set[int](), dict[int, str]()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            # Outer ones come first, so a line ends with its innermost function.
            functions |= dict.fromkeys(range(node.lineno, (node.end_lineno or 0) + 1), node.name)
        if isinstance(node, ast.Call):
            called = ast.unparse(node.func).rpartition(".")[2]
            passed = {word.arg for word in node.keywords}
            if called in {"Admission", "replace", "_replace", "__replace__"} and names & passed:
                lines.add(node.lineno)
            strings = {arg.value for arg in node.args if isinstance(arg, ast.Constant)}
            if called in {"setattr", "__setattr__"} and names & strings:
                lines.add(node.lineno)
            for word in node.keywords:
                if word.arg == "update" and isinstance(word.value, ast.Dict):
                    keys = {k.value for k in word.value.keys if isinstance(k, ast.Constant)}
                    if names & keys:
                        lines.add(node.lineno)
        elif isinstance(node, ast.Attribute) and isinstance(node.ctx, ast.Store):
            if node.attr in names:
                lines.add(node.lineno)
    return [(line, functions.get(line, "")) for line in sorted(lines)]


def test_only_a_private_jobs_fire_gives_an_admission_a_contained_run() -> None:
    """Whatever else starts such a run comes with a change of its own, which names its place here."""
    planted = """
Admission(agent, contained=policy)
replace(admission, memory_read_only=True)
dataclasses.replace(admission, contained_identity=run)
admission.contained = policy
object.__setattr__(admission, "contained", policy)
admission.model_copy(update={"contained": policy})
RoomFacts(contained=True)
read(admission.contained)
def outer():
    def inner():
        return Admission(contained=policy)
"""
    assert _activations(planted) == [(line, "") for line in (2, 4, 5, 6, 7)] + [(12, "inner")]
    packages = Path(__file__).parents[2]
    found = Counter(
        (path.relative_to(packages).as_posix(), function)
        for path in packages.rglob("*.py")
        if "tests" not in path.relative_to(packages).parts
        and "contained" in (source := path.read_text())
        for _, function in _activations(source)
    )
    # A private job's fire, held to the policy made for it.
    fire = {("core/daimon/core/direct_messages.py", "_contained_fire"): 1}
    assert found == NOT_AN_ADMISSION | fire
