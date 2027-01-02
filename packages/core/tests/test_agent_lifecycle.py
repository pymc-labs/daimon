"""daimon.core.agent_lifecycle: credential-free forks and best-effort delete archival."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import uuid
from collections.abc import Awaitable, Callable, Collection, Iterable, MutableMapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
from anthropic import InternalServerError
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
    build_metadata,
)
from daimon.core.defaults.owned import owned_scope
from daimon.core.defaults.provisioning import derive_guild_account_uuid
from daimon.core.errors import DaimonError, UserFacingError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import find_agent_id_cached, new_resolver_cache
from daimon.core.mcp_auth import mint_agent_mcp_token, token_jti
from daimon.core.mux_backend import resource_scope
from daimon.core.scope import ChannelScopeRef, DeploymentDefault, TenantScopeRef
from daimon.core.specs import AgentSpec
from daimon.core.stores import connection_consents, connections
from daimon.core.stores.access_policy import (
    PolicyBusyError,
    load_access_policy,
)
from daimon.core.stores.agent_avatars import (
    AvatarRow,
    get_agent_avatar,
    get_avatar_by_token,
    get_or_create_avatar,
)
from daimon.core.stores.agent_memory_stores import get_memory_store_id, insert_memory_store
from daimon.core.stores.agent_owners import owner_of
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.mcp_tokens import create_mcp_token_row, get_mcp_token
from daimon.core.stores.scoped_config_read import get_scope
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.db import build_test_engine, isolated_test_schema
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent
from daimon.testing.policy_races import (
    ASSISTANT,
    change_during_rename,
    rename_during_change,
    stored_policy,
)
from daimon.testing.room_spaces import (
    record_steps,
    save_space_agents,
    save_unreadable_policy,
    unreadable_after,
)
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec as RecordSpec
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    build_fake_anthropic,
    list_response,
    make_archive_agent_handler,
    make_fake_memory_store_handler,
)
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import AsyncAdaptedQueuePool
from structlog.testing import capture_logs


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
    await seed_access_policy(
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
    """`active` holds the provider's live agents; a test may add one while this runs."""
    listed = [agent] if active is None else active
    archive = make_archive_agent_handler(name=agent.name)

    def respond(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/agents":
            return list_response([each.model_dump(mode="json") for each in listed])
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


async def _busy(*_args: object, **_kwargs: object) -> None:
    raise PolicyBusyError()


@pytest.mark.parametrize("failure", ["unreadable", "busy"])
async def test_archive_still_clears_scope_rows_when_the_policy_is_out_of_reach(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    """The agent is archived already; a policy that can't be read or locked
    must not leave channels resolving to it. The rule is left for an operator."""
    sessions = db_session_factory
    tenant = await make_tenant(db_session)
    scope = await _seed_archived(db_session, tenant.id, {"doomed": AgentRule(runs_in=("c1",))})

    out_of_reach = contextlib.nullcontext()
    if failure == "unreadable":  # the first read decides whether it may be archived
        out_of_reach = unreadable_after(sessions, tenant_id=tenant.id, reads=1)
    else:
        monkeypatch.setattr(agent_lifecycle, "lock_policy_writes_exclusive_retrying", _busy)
    agent = ma_agent(id="ag_doomed", name="doomed", tenant_id=tenant.id)

    with capture_logs() as logs, out_of_reach:
        await _archive_with_fake_provider(sessions, tenant_id=tenant.id, name="doomed", agent=agent)

    assert "agent_lifecycle.agent_rule_kept" in [line["event"] for line in logs]
    async with sessions() as s:
        assert await get_scope(s, scope=scope) is None
        if failure == "busy":
            assert "doomed" in (await load_access_policy(s, tenant_id=tenant.id)).agent_rules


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
    await seed_access_policy(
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
    await seed_access_policy(db_session, tenant_id=tenant.id, policy=TenantAccessPolicy())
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


async def test_an_archive_without_a_rule_to_remove_does_not_wait_for_the_policy_row(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id = (await make_tenant(db_session)).id
    scope = await _seed_archived(db_session, tenant_id, ASSISTANT)
    doomed = ma_agent(id="agent_doomed", name="doomed", tenant_id=tenant_id)

    async with sessions() as holder, hang_limit("the archive to end while the row is held"):
        row = text("SELECT 1 FROM tenant_access_policies WHERE tenant_id = :t FOR UPDATE")
        assert await holder.scalar(row, {"t": tenant_id}) == 1
        await _archive_with_fake_provider(
            sessions, tenant_id=tenant_id, name="doomed", agent=doomed
        )

    async with sessions() as session:
        bound = await get_scope(session, scope=scope)
    assert bound is None or bound.agent_name is None, "the archive cleared the channel's default"
    assert await stored_policy(sessions, tenant_id) == (
        TenantAccessPolicy(agent_rules=ASSISTANT),
        1,
    )


@pytest.mark.parametrize("meets", [change_during_rename, rename_during_change])
@pytest.mark.parametrize("roles", [(), ("222", "333")], ids=["runs in", "runs in and roles"])
async def test_an_archive_that_meets_a_rename_drops_its_own_rule_and_keeps_the_rename(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    meets: Callable[..., Awaitable[object]],
    roles: tuple[str, ...],
) -> None:
    """Either one first. The agent is gone at the provider by then, so nothing may be left undone."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id = (await make_tenant(db_session)).id
    rule = AgentRule(runs_in=("c1",), invoker_role_ids=roles)
    scope = await _seed_archived(db_session, tenant_id, {"doomed": rule})
    doomed = ma_agent(id="agent_doomed", name="doomed", tenant_id=tenant_id)

    with capture_logs() as logs:
        ended = await meets(
            sessions,
            tenant_id,
            lambda: _archive_with_fake_provider(
                sessions, tenant_id=tenant_id, name="doomed", agent=doomed
            ),
        )

    assert ended is None, ended
    async with sessions() as session:
        bound = await get_scope(session, scope=scope)
    kept = TenantAccessPolicy(agent_rules=ASSISTANT)
    written = "the first policy, helper's rule, the rename, the archive"
    assert await stored_policy(sessions, tenant_id) == (kept, 4), written
    assert bound is None or bound.agent_name is None
    assert "agent_lifecycle.agent_rule_kept" not in [line["event"] for line in logs]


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
            await seed_access_policy(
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
    provider = _Provider(agent, failing_lists={1})
    client = build_fake_anthropic(provider.respond)
    archive = AsyncMock()
    memory = AsyncMock()
    monkeypatch.setattr(agent_lifecycle, "archive_agent", archive)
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

    with pytest.raises(InternalServerError, match="agent list unavailable"):
        await try_archive()

    assert provider.calls == [_LISTED]
    archive.assert_not_awaited()
    memory.assert_not_awaited()
    async with sessions() as session:
        assert await get_scope(session, scope=scope) is not None
        assert "doomed" in (await load_access_policy(session, tenant_id=tenant.id)).agent_rules

    await try_archive()
    assert provider.calls == [_LISTED] * 3, "the retry lists before and after the archive"
    archive.assert_awaited_once()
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
                    subject=Subject(),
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

    async def archive(*_args: object, **_kwargs: object) -> None:
        archive_started.set()
        await release_archive.wait()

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

    monkeypatch.setattr(agent_lifecycle, "archive_agent", archive)
    monkeypatch.setattr(agent_lifecycle, "_clear_references", cleanup)
    monkeypatch.setattr(agent_lifecycle, "archive_memory_store_best_effort", memory)
    provider = _Provider(agent)
    client = build_fake_anthropic(provider.respond)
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
            assert provider.calls == [_LISTED], "one list before the archive"
            release_archive.set()
            await cleanup_started.wait()
            assert provider.calls == [_LISTED, _LISTED], "one between the archive and the cleanup"
            assert not creator.done()
            release_cleanup.set()
    finally:
        await engine.dispose()

    assert provider.calls == [_LISTED, _LISTED], "nothing else"
    async with observers() as session:
        replacement_pick = await get_scope(session, scope=channel)
        assert replacement_pick is not None and replacement_pick.agent_name == "doomed"


@pytest.mark.parametrize("renamed", [True, False])
async def test_archive_refuses_when_the_target_changed_before_taking_the_lock(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    renamed: bool,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    await db_session.commit()
    old = ma_agent(id="ag_target", name="old", tenant_id=tenant.id)
    moved = ma_agent(id=old.id, name="new", tenant_id=tenant.id)
    active = [old]
    archive = AsyncMock()

    async def list_active(*_args: object, **_kwargs: object) -> list[BetaManagedAgentsAgent]:
        return list(active)

    monkeypatch.setattr(agent_lifecycle, "list_agents_by_tenant", list_active)
    monkeypatch.setattr(agent_lifecycle, "archive_agent", archive)

    async def refuse_stale_archive() -> None:
        with pytest.raises(DaimonError, match="changed.*try again"):
            await _archive_with_fake_provider(sessions, tenant_id=tenant.id, name="old", agent=old)

    async with (
        asyncio.timeout(4),
        asyncio.TaskGroup() as tasks,
        agent_name_lock(sessions, tenant_id=tenant.id, name="old"),
    ):
        archiver = tasks.create_task(refuse_stale_archive())
        await _wait_for_name_lock(sessions, tenant.id, "old", archiver)
        active[:] = [moved] if renamed else []
    archive.assert_not_awaited()


async def test_archive_keeps_a_replacement_avatar_with_the_same_normalised_name(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    archived = ma_agent(id="ag_target", name="Helper", tenant_id=tenant.id)
    live = ma_agent(id="ag_live", name="helper", tenant_id=tenant.id)
    avatar = await get_or_create_avatar(db_session, tenant_id=tenant.id, agent_name="helper")
    await seed_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            agent_rules={"Helper": AgentRule(runs_in=("c1",)), "helper": AgentRule(runs_in=("c2",))}
        ),
    )
    await db_session.commit()
    await _archive_with_fake_provider(
        sessions, tenant_id=tenant.id, name="Helper", agent=archived, active=[archived, live]
    )
    async with sessions() as session:
        assert (
            await get_avatar_by_token(session, token=avatar.token, sha12=avatar.sha256[:12])
            is not None
        )
        assert set((await load_access_policy(session, tenant_id=tenant.id)).agent_rules) == {
            "helper"
        }


def _unavailable() -> httpx.Response:
    return httpx.Response(
        500,
        headers={"x-should-retry": "false"},  # no backoff in a test
        json={
            "type": "error",
            "error": {"type": "api_error", "message": "agent list unavailable"},
        },
    )


def _malformed() -> httpx.Response:
    """Synthetic: a success cut short."""
    return httpx.Response(200, headers={"content-type": "application/json"}, content=b'{"data": [')


def _html() -> httpx.Response:
    """Synthetic, as a proxy may answer."""
    return httpx.Response(200, headers={"content-type": "text/html"}, content=b"<html></html>")


def _null() -> httpx.Response:
    """Synthetic."""
    return httpx.Response(200, headers={"content-type": "application/json"}, content=b"null")


def _empty() -> httpx.Response:
    """Synthetic."""
    return httpx.Response(200, headers={"content-type": "application/json"}, content=b"{}")


class _Provider:
    """Anthropic's live agent list and archive, with every request it was sent.
    `failing_lists` counts from one; those lists answer with `failure`."""

    def __init__(
        self,
        *agents: BetaManagedAgentsAgent,
        failing_lists: Collection[int] = (),
        failure: Callable[[], httpx.Response] = _unavailable,
    ) -> None:
        self.agents = agents
        self.failing_lists = failing_lists
        self.failure = failure
        self.calls: list[tuple[str, str]] = []

    def respond(self, request: httpx.Request) -> httpx.Response:
        self.calls.append((request.method, request.url.path))
        if request.method == "GET" and request.url.path == "/v1/agents":
            if self.calls.count(_LISTED) in self.failing_lists:
                return self.failure()
            return list_response(
                [a.model_dump(mode="json") for a in self.agents if a.id not in self.archived]
            )
        return make_archive_agent_handler()(request)

    @property
    def archived(self) -> list[str]:
        return [path.split("/")[3] for method, path in self.calls if method == "POST"]


_LISTED = ("GET", "/v1/agents")


async def _archive(
    sessions: async_sessionmaker[AsyncSession],
    provider: _Provider,
    *,
    tenant_id: uuid.UUID,
    name: str,
    agent: BetaManagedAgentsAgent,
    keyless: bool = False,
) -> None:
    async with build_fake_anthropic(provider.respond) as client:
        if keyless:
            client.api_key = ANTHROPIC_UNCONFIGURED_PLACEHOLDER
        await archive_agent_and_cleanup(
            client,
            sessions,
            tenant_id=tenant_id,
            name=name,
            agent=agent,
            scope=owned_scope(tenant_id, None),
        )


async def _record(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, name: str
) -> BetaManagedAgentsAgent:
    """An agent Daimon stores itself, as a listing shows it."""
    made = await SelfHostedAgents(sessions).create(
        owned_scope(tenant_id, None),
        RecordSpec(
            name=name,
            model=ModelRef(provider="selfhosted", id="z-ai/glm-5.2"),
            metadata=build_metadata(tenant_id=tenant_id, name=name),
        ),
        key=name,
    )
    return ma_agent(id=made.ref.id, name=name, tenant_id=tenant_id)


def _namesakes(tenant_id: uuid.UUID) -> tuple[BetaManagedAgentsAgent, BetaManagedAgentsAgent]:
    old, new = (
        ma_agent(
            id=id_, name="support", tenant_id=tenant_id, created_at=datetime(year, 1, 1, tzinfo=UTC)
        )
        for id_, year in (("ag_old", 2025), ("ag_new", 2026))
    )
    return old, new


@dataclass(frozen=True)
class _Left:
    rule: AgentRule | None
    default: str | None
    avatar: bool
    old_key_works: bool
    new_key_works: bool


@dataclass(frozen=True)
class _Held:
    """What the name `support` has: a rule, channel c1 and an avatar; and a key of each of the
    two agents `_namesakes` makes."""

    tenant_id: uuid.UUID
    avatar: AvatarRow
    old_key: uuid.UUID
    new_key: uuid.UUID

    async def left(self, sessions: async_sessionmaker[AsyncSession]) -> _Left:
        async with sessions() as s:
            policy = await load_access_policy(s, tenant_id=self.tenant_id)
            room = await get_scope(
                s, scope=ChannelScopeRef(tenant_id=self.tenant_id, channel_id="c1")
            )
            avatar = await get_agent_avatar(s, tenant_id=self.tenant_id, agent_name="support")
            old, new = [await get_mcp_token(s, jti=jti) for jti in (self.old_key, self.new_key)]
        assert old is not None and new is not None
        if avatar is not None:
            kept = (self.avatar.token, self.avatar.sha256)
            assert (avatar.token, avatar.sha256) == kept, "not another image"
        return _Left(
            rule=policy.agent_rules.get("support"),
            default=None if room is None else room.agent_name,
            avatar=avatar is not None,
            old_key_works=old.revoked_at is None,
            new_key_works=new.revoked_at is None,
        )


async def _hold_name(session: AsyncSession, tenant: TenantRow) -> _Held:
    account = await make_account(session, tenant=tenant)
    await set_fields(
        session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="c1"),
        tenant_id=tenant.id,
        agent_name="support",
    )
    policy = await load_access_policy(session, tenant_id=tenant.id)
    rules = {"support": AgentRule(runs_in=("c1",))}
    await seed_access_policy(
        session, tenant_id=tenant.id, policy=policy.model_copy(update={"agent_rules": rules})
    )
    avatar = await get_or_create_avatar(session, tenant_id=tenant.id, agent_name="support")
    keys = {"ag_old": uuid.uuid4(), "ag_new": uuid.uuid4()}
    for agent_id, jti in keys.items():
        await create_mcp_token_row(
            session,
            jti=jti,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=str(derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id)),
            label=None,
            created_at=datetime.now(UTC),
            purpose="coding",
        )
    await session.commit()
    return _Held(tenant.id, avatar, keys["ag_old"], keys["ag_new"])


@pytest.mark.parametrize(
    ("agents", "said", "asked"),
    [
        (
            {"Acme": "support", "Beta": "other"},
            "This agent can't be archived yet. It answers for the Space 'Acme'. Change the "
            "Space's agent first. Whoever runs Daimon can do that.",
            2,
        ),
        (
            {"Acme": "support", "Beta": "support"},
            "This agent can't be archived yet. It answers for the Spaces 'Acme' and 'Beta'. "
            "Change the agent of these Spaces first. Whoever runs Daimon can do that.",
            2,
        ),
        (
            {"Acme": "support", "Beta": "support", "Core": "support"},
            "This agent can't be archived yet. It answers for the Spaces 'Acme', 'Beta' and "
            "'Core'. Change the agent of these Spaces first. Whoever runs Daimon can do that.",
            2,
        ),
        (
            None,
            "The access settings here could not be read, so nothing was archived. Ask an admin to "
            "check them.",
            0,
        ),
    ],
    ids=["one", "two", "three", "unreadable settings"],
)
async def test_an_agent_that_answers_a_saved_space_is_not_archived(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    agents: dict[str, str | None] | None,
    said: str,
    asked: int,
) -> None:
    """Archived, the Space's people would get no answer. The spaces switch is off here:
    a saved Space counts before it is turned on. Settings that can't be read may hold one."""
    tenant = await make_tenant(db_session)
    room = ChannelScopeRef(tenant_id=tenant.id, channel_id="c1")
    await set_fields(db_session, scope=room, tenant_id=tenant.id, agent_name="support")
    if agents is None:
        await save_unreadable_policy(db_session, tenant_id=tenant.id)
    else:
        await save_space_agents(db_session, tenant_id=tenant.id, agents=agents)
    await db_session.commit()
    support = ma_agent(id="ag_support", name="support", tenant_id=tenant.id)
    provider = _Provider(support, ma_agent(id="ag_other", name="other", tenant_id=tenant.id))

    with pytest.raises(UserFacingError) as refused:
        await _archive(
            db_session_factory, provider, tenant_id=tenant.id, name="support", agent=support
        )

    assert str(refused.value) == said
    assert provider.calls == [_LISTED] * asked, "nothing was archived"
    async with db_session_factory() as s:
        kept = await get_scope(s, scope=room)
    assert kept is not None and kept.agent_name == "support", "its channel keeps it"


@pytest.mark.parametrize(
    ("spaces", "looked_up"),
    [
        ({}, []),
        ({"Acme": None}, []),
        ({"Acme": "other"}, ["record read", "list"]),
        ({"Acme": "other", "Beta": "other"}, ["record read", "list"]),
        # The shared listing holds every name it found; a name it lacks is listed for again.
        ({"Acme": "other", "Beta": "gone"}, ["record read", "list"] * 2),
        ({"Acme": "gone", "Beta": "other"}, ["record read", "list", "record read"]),
    ],
    ids=[
        "no Space",
        "a Space without an agent",
        "another agent",
        "another agent twice",
        "another agent, then a missing one",
        "a missing agent, then another one",
    ],
)
async def test_an_agent_that_answers_no_space_is_archived_right_after_the_lookups(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    spaces: dict[str, str | None],
    looked_up: list[str],
) -> None:
    """With no Space naming an agent nothing is looked up. Otherwise the lookups follow the
    last read of the settings, and only their own savepoint ends before the archive."""
    tenant = await make_tenant(db_session)
    room = ChannelScopeRef(tenant_id=tenant.id, channel_id="c1")
    await set_fields(db_session, scope=room, tenant_id=tenant.id, agent_name="support")
    await save_space_agents(db_session, tenant_id=tenant.id, agents=spaces)
    await db_session.commit()
    support = ma_agent(id="ag_support", name="support", tenant_id=tenant.id)
    steps: list[str] = []

    class Stepping(_Provider):
        def respond(self, request: httpx.Request) -> httpx.Response:
            steps.append("list" if request.method == "GET" else "archive")
            return super().respond(request)

    provider = Stepping(support, ma_agent(id="ag_other", name="other", tenant_id=tenant.id))
    with record_steps(db_session_factory, steps):
        await _archive(
            db_session_factory, provider, tenant_id=tenant.id, name="support", agent=support
        )

    until_archive = steps[: steps.index("archive") + 1]
    assert until_archive == [
        "name lock",
        "policy read",
        "list",
        "record read",
        *looked_up,
        "archive",
    ], "the listing and its records are the archive's own"
    assert provider.calls == [
        *[_LISTED] * (1 + looked_up.count("list")),
        ("POST", "/v1/agents/ag_support/archive"),
        _LISTED,  # which names are still used
    ]
    async with db_session_factory() as s:
        assert await get_scope(s, scope=room) is None, "its channel falls back"


async def test_nothing_waits_between_the_last_lookup_and_the_archive(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Every statement counts here, not only the named ones."""
    tenant = await make_tenant(db_session)
    await save_space_agents(db_session, tenant_id=tenant.id, agents={"Acme": "other"})
    await db_session.commit()
    support = ma_agent(id="ag_support", name="support", tenant_id=tenant.id)
    steps: list[str] = []

    class Stepping(_Provider):
        def respond(self, request: httpx.Request) -> httpx.Response:
            steps.append("list" if request.method == "GET" else "archive")
            return super().respond(request)

    provider = Stepping(support, ma_agent(id="ag_other", name="other", tenant_id=tenant.id))
    with record_steps(db_session_factory, steps, other="another statement"):
        await _archive(
            db_session_factory, provider, tenant_id=tenant.id, name="support", agent=support
        )

    archive = steps.index("archive")
    assert steps[archive - 1] == "list"
    assert "policy read" not in steps[steps.index("list") : archive]


@pytest.mark.parametrize("newer", ["gone", "just made"])
async def test_an_archive_is_decided_on_the_lookup_and_not_on_the_first_listing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], newer: str
) -> None:
    """A newer namesake that is gone by the lookup leaves the older one answering, so it
    stays; one made by then answers instead, so the older one may go, and the newer one keeps
    what the name had."""
    tenant = await make_tenant(db_session)
    await save_space_agents(db_session, tenant_id=tenant.id, agents={"Acme": "support"})
    old, new = _namesakes(tenant.id)
    held = await _hold_name(db_session, tenant)

    class Changing(_Provider):
        def respond(self, request: httpx.Request) -> httpx.Response:
            looking_up = len(self.calls) > 0
            self.agents = (old, new) if looking_up == (newer == "just made") else (old,)
            return super().respond(request)

    provider = Changing()
    archive = _archive(db_session_factory, provider, tenant_id=tenant.id, name="support", agent=old)
    if newer == "gone":
        with pytest.raises(UserFacingError, match="It answers for the Space 'Acme'"):
            await archive
        assert provider.archived == []
    else:
        await archive
        assert provider.archived == ["ag_old"]
    assert await held.left(db_session_factory) == _Left(
        rule=AgentRule(runs_in=("c1",)),
        default="support",
        avatar=True,
        old_key_works=newer == "gone",
        new_key_works=True,
    )


class _ListFailsAfterArchive(_Provider):
    """The list after the archive can fail; `made` appears while the archive runs."""

    def __init__(
        self,
        *agents: BetaManagedAgentsAgent,
        made: tuple[BetaManagedAgentsAgent, ...] = (),
        failure: Callable[[], httpx.Response] | None = _unavailable,
    ) -> None:
        if failure is None:
            super().__init__(*agents)
        else:
            super().__init__(*agents, failing_lists={2}, failure=failure)
        self.made = made

    def respond(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            self.agents = (*self.agents, *self.made)
        return super().respond(request)


_NAME_KEPT = _Left(
    rule=AgentRule(runs_in=("c1",)),
    default="support",
    avatar=True,
    old_key_works=False,
    new_key_works=True,
)
_NAME_CLEARED = _Left(
    rule=None, default=None, avatar=False, old_key_works=False, new_key_works=True
)


def _warned(logs: Sequence[MutableMapping[str, object]]) -> list[tuple[object, ...]]:
    said = ("event", "tenant_id", "ma_agent_id", "agent_names", "decided_from")
    return [tuple(log.get(k) for k in said) for log in logs if log["log_level"] == "warning"]


def _list_failed(tenant_id: uuid.UUID) -> tuple[object, ...]:
    return (
        "agent_ownership.list_after_archive_failed",
        str(tenant_id),
        "ag_old",
        ("support",),
        "the listing before the archive",
    )


@pytest.mark.parametrize(
    ("namesake", "failure", "left"),
    [
        ("made during the archive", None, _NAME_KEPT),
        ("none", None, _NAME_CLEARED),
        ("none", _unavailable, _NAME_CLEARED),
        ("none", _malformed, _NAME_CLEARED),
        ("there before", _unavailable, _NAME_KEPT),
        ("there before", _malformed, _NAME_KEPT),
        ("there before", _html, _NAME_KEPT),
        ("there before", _null, _NAME_KEPT),
    ],
)
async def test_an_archive_clears_a_name_only_when_no_other_agent_uses_it(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    namesake: str,
    failure: Callable[[], httpx.Response] | None,
    left: _Left,
) -> None:
    """No Space is saved. The names still used are listed once the archive is done; when that
    list fails, the one before the archive decides and the archive stands."""
    tenant = await make_tenant(db_session)
    old, new = _namesakes(tenant.id)
    held = await _hold_name(db_session, tenant)
    provider = _ListFailsAfterArchive(
        *((old, new) if namesake == "there before" else (old,)),
        made=(new,) if namesake == "made during the archive" else (),
        failure=failure,
    )

    with capture_logs() as logs:
        await _archive(db_session_factory, provider, tenant_id=tenant.id, name="support", agent=old)

    assert await held.left(db_session_factory) == left
    assert _warned(logs) == ([] if failure is None else [_list_failed(tenant.id)])
    assert provider.calls == [_LISTED, ("POST", "/v1/agents/ag_old/archive"), _LISTED]


async def test_known_limit_an_empty_answer_after_the_archive_is_believed(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Not wanted, only accepted: `{}` reads as a list with no agents, so it is no failure and
    the name is cleared although another agent has it."""
    tenant = await make_tenant(db_session)
    old, new = _namesakes(tenant.id)
    held = await _hold_name(db_session, tenant)
    provider = _ListFailsAfterArchive(old, new, failure=_empty)

    with capture_logs() as logs:
        await _archive(db_session_factory, provider, tenant_id=tenant.id, name="support", agent=old)

    assert await held.left(db_session_factory) == _NAME_CLEARED
    assert _warned(logs) == []
    assert provider.calls == [_LISTED, ("POST", "/v1/agents/ag_old/archive"), _LISTED]


async def test_known_limit_a_namesake_made_during_an_archive_loses_its_rule_if_the_list_fails(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Not wanted, only accepted: nothing then shows that the newer agent exists. Keeping
    every name when the listing fails could leave a channel pointing at an archived agent when
    no replacement exists."""
    tenant = await make_tenant(db_session)
    old, new = _namesakes(tenant.id)
    held = await _hold_name(db_session, tenant)

    with capture_logs() as logs:
        await _archive(
            db_session_factory,
            _ListFailsAfterArchive(old, made=(new,)),
            tenant_id=tenant.id,
            name="support",
            agent=old,
        )

    assert _warned(logs) == [_list_failed(tenant.id)]
    assert await held.left(db_session_factory) == _NAME_CLEARED


async def test_a_daimon_records_archive_waits_for_its_store_after_the_lookup(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The accepted limit: the store takes its own lock, and reads its rows, after the check.
    An archive or a save in that moment can slip past."""
    tenant = await make_tenant(db_session)
    await save_space_agents(db_session, tenant_id=tenant.id, agents={"Acme": "other"})
    await db_session.commit()
    doomed = await _record(db_session_factory, tenant.id, "doomed")
    await _record(db_session_factory, tenant.id, "other")
    steps: list[str] = []

    with record_steps(db_session_factory, steps):
        await _archive(
            db_session_factory,
            _Provider(),
            tenant_id=tenant.id,
            name="doomed",
            agent=doomed,
            keyless=True,
        )

    assert steps[: steps.index("record archived") + 1] == [
        "name lock",
        "policy read",
        "record read",  # the archive's own listing
        "record read",  # the lookup: `other` answers
        "record read",  # is it this tenant's
        "record store lock",
        "record read",
        "record archived",
    ]


async def test_an_archive_that_only_changes_which_agent_answers_is_not_refused(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The accepted limit: `Default` reaches Anthropic's agent of that spelling while both
    `default` and `daimon` are stored here. Without `default` it reaches `daimon`."""
    tenant = await make_tenant(db_session)
    await save_space_agents(db_session, tenant_id=tenant.id, agents={"Acme": "Default"})
    await db_session.commit()
    default = await _record(db_session_factory, tenant.id, "default")
    daimon = await _record(db_session_factory, tenant.id, "daimon")
    provider = _Provider(ma_agent(id="ag_spelled", name="Default", tenant_id=tenant.id))

    async def answer() -> str | None:
        async with build_fake_anthropic(provider.respond) as client:
            return await find_agent_id_cached(
                client,
                new_resolver_cache(),
                tenant_id=tenant.id,
                name="Default",
                records=db_session_factory,
            )

    assert await answer() == "ag_spelled"
    await _archive(db_session_factory, provider, tenant_id=tenant.id, name="default", agent=default)
    assert await answer() == daimon.id, "the Space still gets an agent"


_SPACE_CHECKS = ("refuse_archive_of_a_spaces_agent(", "why_cleanup_keeps_agent(")
_ARCHIVE_WITHOUT_THE_SPACE_CHECK = {
    ("agent_convert.py", "convert_agent_to_daimon"): "owed before Spaces are turned on",
    ("agent_convert.py", "convert_agent_to_anthropic"): "owed before Spaces are turned on",
    ("agent_lifecycle.py", "_discard_created"): "owed before Spaces are turned on",
    ("agent_rename.py", "_archive_retired"): "owed before Spaces are turned on",
    ("defaults/preflight.py", "check_model_accepted"): "a throwaway agent",
    ("evals/runner/turns.py", "_opened"): "an eval's own fork",
    ("evals/runner/turns.py", "_own"): "an eval's own fork",
    ("ma.py", "delete_entire_workspace_for_testing"): "empties a test workspace",
    ("mux_compat.py", "archive_agent"): "the provider call itself",
    ("neutral_resources.py", "_delete_native"): "another provider's catalog agent, which no "
    "Space name reaches",
    ("tenant_retirement.py", "deleters"): "the workspace is erased with its Spaces",
    ("workspace_move_copy.py", "archive_agent"): "the provider call itself",
    ("workspace_move_copy.py", "retire_dropped_copies"): "a copy whose source is gone",
}


def _agent_archive_lines(function: ast.AST) -> list[int]:
    """Where `function` archives or deletes an agent, or hands on the call that does."""
    return [
        node.lineno
        for node in ast.walk(function)
        if isinstance(node, ast.Name)
        and node.id == "archive_agent"
        or isinstance(node, ast.Attribute)
        and (
            node.attr == "archive_agent"
            or node.attr in {"archive", "delete"}
            and ast.unparse(node.value).split(".")[-1] in {"agents", "records"}
        )
    ]


def _asks_right_before(function: ast.AST, archive: int) -> bool:
    """Whether the check is the last await, `async with` or `async for` written before line
    `archive`."""
    waits = [
        (node.lineno, ast.unparse(node.value) if isinstance(node, ast.Await) else "")
        for node in ast.walk(function)
        if isinstance(node, ast.Await | ast.AsyncWith | ast.AsyncFor) and node.lineno < archive
    ]
    return bool(waits) and max(waits)[1].startswith(_SPACE_CHECKS)


def _renamed_archives(path: str, tree: ast.Module) -> list[str]:
    """Where a file gives the archive call another name, which the scan would not find."""
    lines = [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
        and any(a.name == "archive_agent" != (a.asname or a.name) for a in node.names)
    ]
    for node in tree.body:
        for each in node.body if isinstance(node, ast.ClassDef) else [node]:
            if not isinstance(each, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                lines += _agent_archive_lines(each)
    return [f"{path}:{line}: import and call archive_agent under its own name" for line in lines]


def _scan_archives(
    sources: Iterable[tuple[str, str]],
) -> tuple[set[tuple[str, str]], set[tuple[str, str]], list[str]]:
    """The functions in `sources` (path, text) that archive an agent right after the check,
    those that do not, and the places that rename the archive call.

    Reads the source order only, not whether a line is reached or what a callee waits for."""
    checked: set[tuple[str, str]] = set()
    unchecked: set[tuple[str, str]] = set()
    renamed: list[str] = []
    for path, source in sources:
        if not any(each in source for each in ("archive_agent", ".archive", ".delete")):
            continue
        tree = ast.parse(source)
        if "archive_agent" in source:
            renamed += _renamed_archives(path, tree)
        for node in tree.body:
            functions = node.body if isinstance(node, ast.ClassDef) else [node]
            for function in functions:
                if not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef) or not (
                    archives := _agent_archive_lines(function)
                ):
                    continue
                asks = all(_asks_right_before(function, line) for line in archives)
                (checked if asks else unchecked).add((path, function.name))
    return checked, unchecked, renamed


def test_every_agent_archive_asks_the_spaces_first_or_says_why_not() -> None:
    """The tests above prove that each archive is guarded; this one finds a new archive.

    Takes about six seconds because it searches core and every adapter for archive callers,
    including callers absent from the known list."""
    root = Path(agent_lifecycle.__file__).parent
    adapters = root.parents[2] / "adapters"
    checked, unchecked, renamed = _scan_archives(
        (path.relative_to(base).as_posix(), path.read_text())
        for base, files in ((root, "**/*.py"), (adapters, "*/daimon/**/*.py"))
        for path in base.glob(files)
    )
    assert renamed == []
    assert checked == {
        ("agent_lifecycle.py", "archive_agent_and_cleanup"),
        ("channel_copies.py", "archive_channel_copy"),
        ("defaults/reconcile_agents.py", "reconcile_agent"),
        ("defaults/sweep.py", "sweep_removed_agents"),
    }
    assert unchecked == set(_ARCHIVE_WITHOUT_THE_SPACE_CHECK)


@pytest.mark.parametrize(
    ("source", "unlisted", "renamed"),
    [
        (
            "from daimon.core.mux_compat import archive_agent as retire\n"
            "async def clear(client):\n"
            "    await retire(client)\n",
            set[tuple[str, str]](),
            ["new.py:1: import and call archive_agent under its own name"],
        ),
        (
            "from daimon.core.mux_compat import archive_agent\n"
            "retire = archive_agent\n"
            "async def clear(client):\n"
            "    await retire(client)\n",
            set[tuple[str, str]](),
            ["new.py:2: import and call archive_agent under its own name"],
        ),
        (
            "from daimon.core.mux_compat import archive_agent\n"
            "async def retire(client):\n"
            "    await archive_agent(client)\n"
            "async def clear(client):\n"
            "    await retire(client)\n",
            {("new.py", "retire")},
            list[str](),
        ),
        (
            "from daimon.core.mux_compat import archive_agent\n"
            "async def clear(client, session):\n"
            "    await refuse_archive_of_a_spaces_agent(client)\n"
            "    await session.flush()\n"
            "    await archive_agent(client)\n",
            {("new.py", "clear")},
            list[str](),
        ),
        (
            "from daimon.core.mux_compat import archive_agent\n"
            "async def clear(client, session):\n"
            "    await refuse_archive_of_a_spaces_agent(client)\n"
            "    async with agent_name_lock(session):\n"
            "        await archive_agent(client)\n",
            {("new.py", "clear")},
            list[str](),
        ),
        (
            "from daimon.core.mux_compat import archive_agent\n"
            "class Cleaner:\n"
            "    retire = archive_agent\n"
            "    async def clear(self, client):\n"
            "        await self.retire(client)\n",
            set[tuple[str, str]](),
            ["new.py:3: import and call archive_agent under its own name"],
        ),
    ],
    ids=[
        "an import alias",
        "a module alias",
        "an unlisted helper",
        "a wait after the check",
        "a lock taken after the check",
        "a class alias",
    ],
)
def test_the_archive_scan_finds_an_archive_that_escapes_the_check(
    source: str, unlisted: set[tuple[str, str]], renamed: list[str]
) -> None:
    checked, unchecked, found = _scan_archives([("new.py", source)])
    assert checked == set()
    assert unchecked - set(_ARCHIVE_WITHOUT_THE_SPACE_CHECK) == unlisted
    assert found == renamed
