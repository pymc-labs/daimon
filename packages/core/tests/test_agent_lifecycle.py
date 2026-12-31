"""daimon.core.agent_lifecycle: credential-free forks and best-effort delete archival."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import httpx
import pytest
from anthropic import APIStatusError
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core import agent_editing, agent_lifecycle, agent_ownership
from daimon.core._models import ThreadModelConsent
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.agent_lifecycle import (
    archive_agent_and_cleanup,
    archive_memory_store_best_effort,
)
from daimon.core.agent_ownership import agent_name_lock
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.authz import Subject, Surface
from daimon.core.channel_rules import ChannelRuleRefused, set_agent_rule
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_READER_OF,
    MA_METADATA_KEY_READER_SOURCE,
)
from daimon.core.defaults.provisioning import derive_guild_account_uuid
from daimon.core.errors import DaimonError, UserFacingError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_agent_mcp_token, token_jti
from daimon.core.mux_backend import resource_scope
from daimon.core.scope import ChannelScopeRef, DeploymentDefault, TenantScopeRef
from daimon.core.specs import AgentSpec
from daimon.core.stores import access_policy, connection_consents, connections
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    PolicyBusyError,
    load_access_policy,
    set_access_policy,
)
from daimon.core.stores.agent_avatars import get_avatar_by_token, get_or_create_avatar
from daimon.core.stores.agent_memory_stores import get_memory_store_id, insert_memory_store
from daimon.core.stores.agent_owners import owner_of
from daimon.core.stores.mcp_tokens import create_mcp_token_row, get_mcp_token
from daimon.core.stores.scoped_config_read import get_scope
from daimon.core.stores.scoped_config_write import set_fields
from daimon.testing.db import archive_policy_condition, build_test_engine, isolated_test_schema
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    build_fake_anthropic,
    list_response,
    make_archive_agent_handler,
    make_fake_memory_store_handler,
)
from mux.testing.isolated_sdk import build_async_anthropic
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import AsyncAdaptedQueuePool


async def test_archive_best_effort_happy_path(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id = uuid.uuid4()
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))

    store_id = "memstore_archive_happy"
    async with db_session_factory() as s, s.begin():
        await insert_memory_store(
            s, tenant_id=tenant.id, agent_id=agent_id, memory_store_id=store_id
        )
    state.stores[store_id] = {"archived_at": None}

    await archive_memory_store_best_effort(
        anthropic=client,
        sessionmaker=db_session_factory,
        tenant_id=tenant.id,
        agent_id=agent_id,
        log_context={"tenant_id": str(tenant.id), "agent_name": "doomed"},
    )

    assert state.stores[store_id]["archived_at"] is not None
    async with db_session_factory() as s:
        assert await get_memory_store_id(s, tenant_id=tenant.id, agent_id=agent_id) is None


async def test_archive_best_effort_degrades_on_api_error(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A transient MA outage on the archive call must not raise; the DB
    binding remains untouched (inert — nothing re-reads an archived agent)."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id = uuid.uuid4()

    store_id = "memstore_archive_degrade"
    async with db_session_factory() as s, s.begin():
        await insert_memory_store(
            s, tenant_id=tenant.id, agent_id=agent_id, memory_store_id=store_id
        )

    def failing_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            500,
            json={"type": "error", "error": {"type": "api_error", "message": "boom"}},
        )

    client = build_fake_anthropic(failing_handler)

    # Must not raise despite the 500 from the store archive.
    await archive_memory_store_best_effort(
        anthropic=client,
        sessionmaker=db_session_factory,
        tenant_id=tenant.id,
        agent_id=agent_id,
        log_context={"tenant_id": str(tenant.id), "agent_name": "doomed"},
    )

    async with db_session_factory() as s:
        assert await get_memory_store_id(s, tenant_id=tenant.id, agent_id=agent_id) == store_id


async def _seed_archived(
    session: AsyncSession, tenant_id: uuid.UUID, rules: dict[str, AgentRule]
) -> ChannelScopeRef:
    scope = ChannelScopeRef(tenant_id=tenant_id, channel_id="c1")
    await set_fields(session, scope=scope, tenant_id=tenant_id, agent_name="doomed")
    await set_access_policy(
        session, tenant_id=tenant_id, policy=TenantAccessPolicy(agent_rules=rules)
    )
    await session.commit()
    return scope


async def _archive_with_fake_provider(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    name: str,
    agent: BetaManagedAgentsAgent,
    active: list[BetaManagedAgentsAgent] | None = None,
) -> None:
    archive = make_archive_agent_handler(name=agent.name)

    def respond(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/agents":
            return list_response(
                [
                    item.model_dump(mode="json")
                    for item in (active if active is not None else [agent])
                ]
            )
        return archive(request)

    async with build_fake_anthropic(respond) as client:
        await archive_agent_and_cleanup(
            client,
            sessions,
            tenant_id=tenant_id,
            name=name,
            agent=agent,
            scope=resource_scope(tenant_id=str(tenant_id)),
        )


async def test_archive_drops_its_rules_and_scope_rows(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    """An archived agent's rule must not outlive it: a later agent taking
    the name, such as a channel copy, would inherit it. A report reader also
    answers to its source's names; those rules are the source's and stay."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    rules = {
        "doomed": AgentRule(runs_in=("c1",)),
        "doomed-ma": AgentRule(runs_in=("c1",)),
        "source": AgentRule(runs_in=("c2",)),
        "bystander": AgentRule(runs_in=("c3",)),
    }
    scope = await _seed_archived(db_session, tenant.id, rules)
    ma_scope = ChannelScopeRef(tenant_id=tenant.id, channel_id="c2")
    await set_fields(db_session, scope=ma_scope, tenant_id=tenant.id, agent_name="doomed-ma")
    await db_session.commit()
    agent = ma_agent(
        id="ag_doomed",
        name="doomed-ma",
        tenant_id=tenant.id,
        metadata={
            MA_METADATA_KEY_NAME: "doomed",
            MA_METADATA_KEY_READER_OF: "x",
            MA_METADATA_KEY_READER_SOURCE: "source",
        },
    )

    await _archive_with_fake_provider(sessions, tenant_id=tenant.id, name="doomed", agent=agent)

    async with sessions() as s:
        policy = await load_access_policy(s, tenant_id=tenant.id)
        assert policy.agent_rules == {
            "source": AgentRule(runs_in=("c2",)),
            "bystander": AgentRule(runs_in=("c3",)),
        }, "only the archived agent's own names lose their rule"
        assert await get_scope(s, scope=scope) is None, "scope rows naming it are cleared too"
        assert await get_scope(s, scope=ma_scope) is None, "under each of its own names"


async def test_archive_refuses_an_agent_named_by_any_stored_space(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    from daimon.core.spaces import from_yaml_spaces

    tenant = await make_tenant(db_session)
    policy = TenantAccessPolicy.model_validate(
        from_yaml_spaces(
            {
                "clients": {"guest_roles": ["456"], "agent": "ＳＵＰＰＯＲＴ"},
                "partners": {"guest_roles": ["789"], "agent": "Support"},
            },
            strict_ids=False,
        )
    )
    await set_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    await db_session.commit()
    agent = ma_agent(id="ag_support", name="support", tenant_id=tenant.id)
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)

    with pytest.raises(UserFacingError, match="support answers for clients, partners"):
        await _archive_with_fake_provider(
            sessions, tenant_id=tenant.id, name="support", agent=agent
        )

    async with sessions() as session:
        kept = await load_access_policy(session, tenant_id=tenant.id)
    assert kept == policy


async def _busy(*_args: object, **_kwargs: object) -> None:
    raise PolicyBusyError()


@pytest.mark.parametrize("failure", ["unreadable", "busy"])
async def test_archive_refuses_when_the_policy_cannot_be_checked(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    """The archive cannot clear an agent until it can rule out a Space naming it."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    scope = await _seed_archived(db_session, tenant.id, {"doomed": AgentRule(runs_in=("c1",))})

    agent = ma_agent(id="ag_doomed", name="doomed", tenant_id=tenant.id)
    with monkeypatch.context() as patch:
        patch.setattr(access_policy, "POLICY_LOCK_RETRY_S", 0)
        async with archive_policy_condition(sessions, tenant_id=tenant.id, kind=failure):
            with pytest.raises(
                AccessPolicyUnreadable if failure == "unreadable" else PolicyBusyError
            ):
                await _archive_with_fake_provider(
                    sessions, tenant_id=tenant.id, name="doomed", agent=agent
                )
    async with sessions() as session:
        assert await get_scope(session, scope=scope) is not None
        if failure == "unreadable":
            assert (
                await session.scalar(
                    text(
                        "SELECT jsonb_typeof(policy) FROM tenant_access_policies WHERE tenant_id=:id"
                    ),
                    {"id": tenant.id},
                )
                == "null"
            )
        else:
            assert (await load_access_policy(session, tenant_id=tenant.id)).agent_rules == {
                "doomed": AgentRule(runs_in=("c1",))
            }


async def test_archive_drops_rows_keyed_by_its_id(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """No agents table cascades, so rows keyed by the agent's id go explicitly, and its
    keys are revoked: no lookup finds it, so no rule would hold what they read."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_doomed")
    keys: dict[str, uuid.UUID] = {}
    for name, agent_id in (("doomed", agent_uuid), ("other", uuid.uuid4())):
        token = await mint_agent_mcp_token(
            db_session,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=agent_id,
            label=None,
            secret=b"s" * 32,
            now=datetime.now(UTC),
            purpose="coding",
        )
        keys[name] = token_jti(token)
    keys["running"] = uuid.uuid4()
    await create_mcp_token_row(
        db_session,
        jti=keys["running"],
        account_id=account.id,
        tenant_id=tenant.id,
        agent_id=str(agent_uuid),
        label=None,
        created_at=datetime.now(UTC),
        purpose="internal",
    )
    db_session.add(
        ThreadModelConsent(
            tenant_id=tenant.id,
            platform="slack",
            thread_id="t1",
            agent_id=agent_uuid,
            revision={},
            digest="d",
        )
    )
    await db_session.commit()
    agent = ma_agent(id="ag_doomed", name="doomed", tenant_id=tenant.id)

    await _archive_with_fake_provider(
        db_session_factory, tenant_id=tenant.id, name="doomed", agent=agent
    )

    async with db_session_factory() as s:
        left = await s.scalar(select(func.count()).select_from(ThreadModelConsent))
        assert left == 0
        doomed = await get_mcp_token(s, jti=keys["doomed"])
        running = await get_mcp_token(s, jti=keys["running"])
        other = await get_mcp_token(s, jti=keys["other"])
        assert doomed is not None and doomed.revoked_at is not None
        assert running is not None and running.revoked_at is not None
        assert other is not None and other.revoked_at is None, "another agent's key stays"


async def test_archive_ends_the_channels_kept_open_for_the_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    docs = await connections.create_connection(
        db_session, tenant_id=tenant.id, key="docs", name="Docs",
        url="https://docs.example.com/mcp", sign_in="none", signed_server=None, added_by=None,
    )  # fmt: skip
    keys = [
        connection_consents.ConsentKey(tenant.id, person.id, agent_id, "discord", "dm:1")
        for agent_id in ("ag_doomed", "ag_kept")
    ]
    for key in keys:
        await connection_consents.allow(db_session, key, docs.id)
    await db_session.commit()
    agent = ma_agent(id="ag_doomed", name="doomed", tenant_id=tenant.id)

    await _archive_with_fake_provider(
        db_session_factory, tenant_id=tenant.id, name="doomed", agent=agent
    )

    async with db_session_factory() as s:
        left = [bool(await connection_consents.held(s, key)) for key in keys]
    assert left == [False, True], "another agent's stays"


async def test_archiving_a_shared_agent_a_private_channel_picks_is_refused_outside_it(
    db_session: AsyncSession,
) -> None:
    """Archive clears every channel's pick of the agent. A private channel that picks
    a shared agent (one with no home) changes only from inside, so the archive waits."""
    from daimon.core.access_policy import ChannelRule
    from daimon.core.agent_lifecycle import archive_sealed_refusal
    from daimon.core.authz import Subject
    from daimon.core.permissions import SEALED_REFUSAL

    tenant = await make_tenant(db_session)
    for channel_id, picked in (("c_seal", "shared-ma"), ("c_open", "shared")):
        await set_fields(
            db_session,
            scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=channel_id),
            tenant_id=tenant.id,
            agent_name=picked,
        )
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            channel_rules={"c_seal": ChannelRule(readers="own", writers="own")}
        ),
    )
    agent = ma_agent(
        id="ag_shared",
        name="shared-ma",
        tenant_id=tenant.id,
        metadata={MA_METADATA_KEY_NAME: "shared"},
    )

    async def refusal(subject: Subject) -> str | None:
        return await archive_sealed_refusal(
            db_session, tenant_id=tenant.id, name="shared", agent=agent, subject=subject
        )

    outside = await refusal(Subject(is_admin=True, origin_channel_ids=frozenset({"c_open"})))
    assert outside is not None and outside.startswith(SEALED_REFUSAL), "its MA name counts too"
    assert await refusal(Subject(is_admin=True, origin_channel_ids=frozenset({"c_seal"}))) is None
    assert await refusal(Subject(is_admin=True, operator=True)) is None, "the operator CLI recovers"
    await set_access_policy(db_session, tenant_id=tenant.id, policy=TenantAccessPolicy())
    assert await refusal(Subject(is_admin=True)) is None, "open channels archive as before"


async def _wait_for_name_lock(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    name: str,
    waiter: asyncio.Task[object],
) -> None:
    query = text(
        "SELECT EXISTS (SELECT 1 FROM pg_locks "
        "WHERE locktype = 'advisory' AND NOT granted AND objsubid = 1 "
        "AND ((classid::bigint << 32) | objid::bigint) = hashtextextended(:key, 0) "
        "AND cardinality(pg_blocking_pids(pid)) > 0)"
    )
    async with sessions() as observer:
        while not waiter.done() and not await observer.scalar(
            query, {"key": f"agent_name:{tenant_id}:{name}"}
        ):
            await asyncio.sleep(0)
    assert not waiter.done(), "the concurrent operation must wait for the name lock"


@pytest.mark.parametrize("reuse_name", [False, True])
async def test_agent_rule_refuses_when_its_agent_is_archived_while_waiting(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    reuse_name: bool,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    await db_session.commit()
    active = [ma_agent(id="ag_old", name="helper", tenant_id=tenant.id)]
    client = build_fake_anthropic(
        lambda _request: list_response([agent.model_dump(mode="json") for agent in active])
    )

    async def write_rule() -> None:
        with pytest.raises(ChannelRuleRefused) as refused:
            await set_agent_rule(
                client,
                sessions,
                tenant_id=tenant.id,
                platform="discord",
                agent_name="helper",
                runs_in=("c1",),
                subject=Subject(is_admin=True),
                default=DeploymentDefault(agent_name="daimon"),
            )
        assert refused.value.reason == "agent_not_found"

    async with (
        client,
        asyncio.timeout(4),
        asyncio.TaskGroup() as tasks,
        agent_name_lock(sessions, tenant_id=tenant.id, name="helper"),
    ):
        writer = tasks.create_task(write_rule())
        await _wait_for_name_lock(sessions, tenant.id, "helper", writer)
        active.clear()
        if reuse_name:
            active.append(ma_agent(id="ag_replacement", name="helper", tenant_id=tenant.id))

    policy = await load_access_policy(db_session, tenant_id=tenant.id)
    assert policy.agent_rules == {}


@pytest.mark.parametrize(
    ("requested_name", "reused_name"),
    [
        ("doomed", "doomed"),
        ("doomed", "provider-name"),
        ("doomed", "config-name"),
        ("daimon", "daimon"),
    ],
)
async def test_archive_cleanup_waits_for_name_reuse(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    requested_name: str,
    reused_name: str,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    await db_session.commit()
    archived = ma_agent(
        id="ag_doomed",
        name="provider-name",
        tenant_id=tenant.id,
        metadata={MA_METADATA_KEY_NAME: "config-name"},
    )
    old_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=archived.id)
    replacement = (
        ma_agent(
            id="ag_replacement",
            name="default",
            tenant_id=tenant.id,
            metadata={MA_METADATA_KEY_NAME: "default", MA_METADATA_KEY_MANAGED: "true"},
        )
        if reused_name == "daimon"
        else ma_agent(id="ag_replacement", name=reused_name, tenant_id=tenant.id)
    )
    active: list[BetaManagedAgentsAgent] = [archived]

    rules = {
        name: AgentRule(runs_in=("c1",))
        for name in (requested_name, "provider-name", "config-name")
    }
    workspace = TenantScopeRef(tenant_id=tenant.id)
    channels = {
        name: ChannelScopeRef(tenant_id=tenant.id, channel_id=f"channel-{name}") for name in rules
    }
    db_session.add(
        ThreadModelConsent(
            tenant_id=tenant.id,
            platform="slack",
            thread_id="t1",
            agent_id=old_id,
            revision={},
            digest="old",
        )
    )
    await db_session.commit()

    async with (
        asyncio.timeout(4),
        asyncio.TaskGroup() as tasks,
        agent_name_lock(sessions, tenant_id=tenant.id, name=reused_name),
    ):
        cleanup = tasks.create_task(
            _archive_with_fake_provider(
                sessions, tenant_id=tenant.id, name=requested_name, agent=archived, active=active
            )
        )
        await _wait_for_name_lock(sessions, tenant.id, reused_name, cleanup)
        active.append(replacement)
        async with sessions.begin() as writer:
            await set_fields(
                writer, scope=workspace, tenant_id=tenant.id, agent_name=requested_name
            )
            for name, channel in channels.items():
                await set_fields(writer, scope=channel, tenant_id=tenant.id, agent_name=name)
            await set_access_policy(
                writer, tenant_id=tenant.id, policy=TenantAccessPolicy(agent_rules=rules)
            )

    async with sessions() as session:
        assert (await load_access_policy(session, tenant_id=tenant.id)).agent_rules == {
            reused_name: rules[reused_name]
        }
        workspace_row = await get_scope(session, scope=workspace)
        if requested_name == reused_name:
            assert workspace_row is not None and workspace_row.agent_name == requested_name
        else:
            assert workspace_row is None
        for name, channel in channels.items():
            channel_row = await get_scope(session, scope=channel)
            if name == reused_name:
                assert channel_row is not None and channel_row.agent_name == reused_name
            else:
                assert channel_row is None
        left = await session.scalar(
            select(func.count())
            .select_from(ThreadModelConsent)
            .where(ThreadModelConsent.agent_id == old_id)
        )
        assert left == 0


async def test_archive_list_failure_leaves_the_agent_and_bindings_retryable(
    db_session: AsyncSession, db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    scope = await _seed_archived(db_session, tenant.id, {"doomed": AgentRule(runs_in=("c1",))})
    agent = ma_agent(id="ag_doomed", name="doomed", tenant_id=tenant.id)
    archive = make_archive_agent_handler(name=agent.name)
    archived: list[str] = []
    listing_available = False

    def respond(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/agents":
            if not listing_available:
                return httpx.Response(400, json={"error": {"message": "agent list unavailable"}})
            return list_response([agent.model_dump(mode="json")])
        if request.method == "POST" and request.url.path.endswith("/archive"):
            archived.append(agent.id)
        return archive(request)

    client = build_fake_anthropic(respond)
    memory = AsyncMock()
    monkeypatch.setattr(agent_lifecycle, "archive_memory_store_best_effort", memory)

    async def try_archive() -> None:
        await archive_agent_and_cleanup(
            client,
            sessions,
            tenant_id=tenant.id,
            name="doomed",
            agent=agent,
            scope=resource_scope(tenant_id=str(tenant.id)),
        )

    with pytest.raises(APIStatusError, match="agent list unavailable"):
        await try_archive()

    assert archived == []
    memory.assert_not_awaited()
    async with sessions() as session:
        assert await get_scope(session, scope=scope) is not None
        assert "doomed" in (await load_access_policy(session, tenant_id=tenant.id)).agent_rules

    listing_available = True
    await try_archive()
    assert archived == ["ag_doomed"]
    memory.assert_awaited_once()
    async with sessions() as session:
        assert await get_scope(session, scope=scope) is None
        assert "doomed" not in (await load_access_policy(session, tenant_id=tenant.id)).agent_rules


class _TwoConnections(AsyncAdaptedQueuePool):
    def _do_get(self):
        assert self.checkedout() < self.size(), "the two-connection pool is exhausted"
        return super()._do_get()


@pytest.mark.parametrize("with_start", [False, True])
async def test_two_creators_can_share_a_two_connection_pool(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    with_start: bool,
) -> None:
    schema = isolated_test_schema(db_committing_engine)
    assert schema is not None
    pooled = build_test_engine(
        db_committing_engine.url.render_as_string(hide_password=False),
        schema,
        poolclass=_TwoConnections,
        pool_size=2,
        max_overflow=0,
    )
    sessions = async_sessionmaker(pooled, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_account(db_session, tenant=tenant, id=derive_guild_account_uuid(tenant.id))
    await db_session.commit()
    both_locked = asyncio.Barrier(2)
    both_started = asyncio.Barrier(2)
    lock_names = agent_ownership.lock_agent_names

    async def lock_together(
        session: AsyncSession, *, tenant_id: uuid.UUID, names: tuple[str, ...]
    ) -> None:
        await lock_names(session, tenant_id=tenant_id, names=names)
        await both_locked.wait()

    monkeypatch.setattr(agent_ownership, "lock_agent_names", lock_together)
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "sk-test")
    client = build_fake_anthropic(lambda request: pytest.fail(f"unexpected HTTP {request.method}"))
    client.api_key = ANTHROPIC_UNCONFIGURED_PLACEHOLDER
    actor = agent_editing.AgentActor(tenant.id, account.id, Subject(), Surface.WEB)
    deps = agent_editing.AgentEditDeps(client, sessions, None, frozenset())
    observers = async_sessionmaker(db_committing_engine, expire_on_commit=False)

    async def start(record_id: str) -> None:
        jti = uuid.uuid4()
        async with sessions.begin() as writer:
            await create_mcp_token_row(
                writer,
                jti=jti,
                account_id=account.id,
                tenant_id=tenant.id,
                agent_id=record_id,
                label=None,
                created_at=datetime.now(UTC),
            )
        async with observers() as reader:
            assert await get_mcp_token(reader, jti=jti) is not None
            agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=record_id)
            assert await owner_of(reader, tenant.id, agent_id) == account.id
        await both_started.wait()

    async def edit(name: str) -> str:
        return await agent_editing.create_agent(
            deps,
            actor=actor,
            spec=AgentSpec(name=name, model="gpt-6-astra"),
            owner=True,
            start=start if with_start else None,
        )

    try:
        async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
            first = tasks.create_task(
                edit("first")
                if with_start
                else agent_lifecycle.create_user_agent(
                    client,
                    sessions,
                    tenant_id=tenant.id,
                    spec=AgentSpec(name="first", model="gpt-6-astra"),
                    account_id=account.id,
                    public_url=None,
                    settings=None,
                    creator_account_id=account.id,
                    taken_message="taken",
                )
            )
            second = tasks.create_task(edit("second"))
        first_result = first.result()
        first_id = first_result if isinstance(first_result, str) else first_result.anthropic_id
        assert first_id is not None and first_id != second.result()
    finally:
        await client.close()
        await pooled.dispose()


async def test_creator_waits_for_archive_and_reference_cleanup(
    db_session: AsyncSession, db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = isolated_test_schema(db_committing_engine)
    assert schema is not None
    engine = build_test_engine(
        db_committing_engine.url.render_as_string(hide_password=False),
        schema,
        poolclass=_TwoConnections,
        pool_size=2,
        max_overflow=0,
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    observers = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    channel = await _seed_archived(db_session, tenant.id, {"doomed": AgentRule(runs_in=("c1",))})
    agent = ma_agent(id="ag_doomed", name="doomed", tenant_id=tenant.id)
    archive_started = asyncio.Event()
    release_archive = asyncio.Event()
    cleanup_started = asyncio.Event()
    release_cleanup = asyncio.Event()
    creator_done = asyncio.Event()

    provider_archive = make_archive_agent_handler(name=agent.name)

    async def respond(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/agents":
            return list_response([agent.model_dump(mode="json")])
        if request.method == "POST" and request.url.path.endswith("/archive"):
            archive_started.set()
            await release_archive.wait()
        return provider_archive(request)

    clear_references = agent_lifecycle._clear_references  # pyright: ignore[reportPrivateUsage]

    async def cleanup(
        session: AsyncSession,
        *,
        tenant_id: uuid.UUID,
        names: tuple[str, ...],
        agent: BetaManagedAgentsAgent,
        keep_avatars: frozenset[str],
    ) -> None:
        cleanup_started.set()
        await release_cleanup.wait()
        await clear_references(
            session, tenant_id=tenant_id, names=names, agent=agent, keep_avatars=keep_avatars
        )

    async def memory(*_args: object, **_kwargs: object) -> None:
        await creator_done.wait()

    async def create() -> None:
        async with (
            agent_name_lock(sessions, tenant_id=tenant.id, name="DOOMED"),
            observers.begin() as writer,
        ):
            assert await get_scope(writer, scope=channel) is None
            await set_fields(writer, scope=channel, tenant_id=tenant.id, agent_name="doomed")
        creator_done.set()

    monkeypatch.setattr(agent_lifecycle, "_clear_references", cleanup)
    monkeypatch.setattr(agent_lifecycle, "archive_memory_store_best_effort", memory)
    client = build_async_anthropic(
        transport=httpx.MockTransport(respond), api_key="test", max_retries=0
    )
    try:
        async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
            tasks.create_task(
                archive_agent_and_cleanup(
                    client,
                    sessions,
                    tenant_id=tenant.id,
                    name="doomed",
                    agent=agent,
                    scope=resource_scope(tenant_id=str(tenant.id)),
                )
            )
            await archive_started.wait()
            creator = tasks.create_task(create())
            await _wait_for_name_lock(observers, tenant.id, "doomed", creator)
            release_archive.set()
            await cleanup_started.wait()
            assert not creator.done()
            release_cleanup.set()
    finally:
        await engine.dispose()

    async with observers() as session:
        replacement_pick = await get_scope(session, scope=channel)
        assert replacement_pick is not None and replacement_pick.agent_name == "doomed"


@pytest.mark.parametrize("renamed", [True, False])
async def test_archive_refuses_when_the_target_changed_before_taking_the_lock(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    renamed: bool,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    await db_session.commit()
    old = ma_agent(id="ag_target", name="old", tenant_id=tenant.id)
    moved = ma_agent(id=old.id, name="new", tenant_id=tenant.id)
    active = [old]

    async def refuse_stale_archive() -> None:
        with pytest.raises(DaimonError, match="changed.*try again"):
            await _archive_with_fake_provider(
                sessions, tenant_id=tenant.id, name="old", agent=old, active=active
            )

    async with (
        asyncio.timeout(4),
        asyncio.TaskGroup() as tasks,
        agent_name_lock(sessions, tenant_id=tenant.id, name="old"),
    ):
        archiver = tasks.create_task(refuse_stale_archive())
        await _wait_for_name_lock(sessions, tenant.id, "old", archiver)
        active[:] = [moved] if renamed else []


async def test_archive_keeps_a_replacement_avatar_with_the_same_normalised_name(
    db_session: AsyncSession, db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    archived = ma_agent(id="ag_target", name="Helper", tenant_id=tenant.id)
    live = ma_agent(id="ag_live", name="helper", tenant_id=tenant.id)
    avatar = await get_or_create_avatar(db_session, tenant_id=tenant.id, agent_name="helper")
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            agent_rules={"Helper": AgentRule(runs_in=("c1",)), "helper": AgentRule(runs_in=("c2",))}
        ),
    )
    await db_session.commit()
    monkeypatch.setattr(
        agent_lifecycle, "list_agents_by_tenant", AsyncMock(return_value=[archived, live])
    )
    await _archive_with_fake_provider(sessions, tenant_id=tenant.id, name="Helper", agent=archived)
    async with sessions() as session:
        assert (
            await get_avatar_by_token(session, token=avatar.token, sha12=avatar.sha256[:12])
            is not None
        )
        assert set((await load_access_policy(session, tenant_id=tenant.id)).agent_rules) == {
            "helper"
        }
