"""Self-hosted ports preserve tenant boundaries and durable mutation receipts."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from daimon.core.stores.selfhosted_resources import (
    SelfHostedAgents,
    SelfHostedEnvironments,
)
from daimon.testing.factories import make_account, make_tenant
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef, PageRequest, Revision, Scope
from mux.contracts.ports import Agents, Environments
from mux.contracts.resources import (
    AgentFilter,
    AgentPatch,
    AgentSpec,
    EnvironmentFilter,
    EnvironmentPatch,
    EnvironmentSpec,
    MCPConnection,
    SkillRef,
)
from mux.drivers.selfhosted.config import HarnessConfig
from mux.errors import OperationConflict, ProviderError, ScopeViolation
from mux.profiles.selfhosted import LOOP
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def scope(tenant: str, account: str | None = None) -> Scope:
    return Scope(
        tenant_id=tenant,
        account_id=account or str(uuid4()),
        principal_id="operator",
        authorization_id="test",
    )


def agent_spec(name: str = "daimon") -> AgentSpec:
    return AgentSpec(
        name=name,
        model=ModelRef(provider=LOOP.provider, id="gpt-6-luna"),
        system="Be helpful.",
        mcp_servers=(
            MCPConnection(
                name="tools",
                url="https://tools.example/mcp",
                credential_ref="HARNESS_MCP_CRED_TOOLS",
            ),
        ),
        skills=(SkillRef(id="analysis"),),
        metadata={"purpose": "test"},
    )


def environment_spec(name: str = "default") -> EnvironmentSpec:
    return EnvironmentSpec(
        name=name,
        execution="self_hosted",
        native_config=ExtensionConfig(
            namespace="selfhosted.environment",
            version=1,
            value={
                "harness_url": "https://harness.example",
                "auth_mode": "bearer_env",
                "auth_ref": "HARNESS_TOKEN",
                "packages_note": "pymc",
            },
        ),
    )


async def test_ports_roundtrip_idempotency_and_tenant_isolation(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    other = await make_tenant(db_session)
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    agents: Agents = SelfHostedAgents(db_session_factory)
    environments: Environments = SelfHostedEnvironments(db_session_factory)
    agent = await agents.create(authorized, agent_spec(), key="agent")
    env = await environments.create(authorized, environment_spec(), key="env")
    assert agent.ref.id.startswith("sh_agent_")
    assert env.ref.id.startswith("sh_env_")
    assert agent.spec == agent_spec()
    assert env.spec == environment_spec()
    assert await agents.retrieve(authorized, agent.ref) == agent
    assert await environments.retrieve(authorized, env.ref) == env
    assert (
        await SelfHostedAgents(db_session_factory).create(authorized, agent_spec(), key="agent")
        == agent
    )
    with pytest.raises(OperationConflict):
        await agents.create(authorized, agent_spec("changed"), key="agent")
    for ref, port in ((agent.ref, agents), (env.ref, environments)):
        with pytest.raises(ScopeViolation):
            await port.retrieve(scope(str(other.id)), ref)
        forged = ref.model_copy(
            update={"tenant_id": str(other.id), "account_scope_id": str(other.id)}
        )
        with pytest.raises(ProviderError) as error:
            await port.retrieve(scope(str(other.id)), forged)
        assert error.value.category == "not_found"
    assert not (
        await agents.list(scope(str(other.id)), filters=AgentFilter(), page=PageRequest())
    ).data


async def test_update_archive_delete_and_replay(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    agents = SelfHostedAgents(db_session_factory)
    agent = await agents.create(authorized, agent_spec(), key="create")
    updated = await agents.update(
        authorized,
        agent.ref,
        AgentPatch(system="New prompt", metadata={"purpose": None, "added": "yes"}),
        expected=agent.revision,
        key="update",
    )
    assert updated.spec.system == "New prompt"
    assert dict(updated.spec.metadata or {}) == {"added": "yes"}
    assert updated.spec.mcp_servers == agent.spec.mcp_servers
    assert updated.revision.local == 2
    assert (
        await agents.update(
            authorized,
            agent.ref,
            AgentPatch(system="New prompt", metadata={"purpose": None, "added": "yes"}),
            expected=agent.revision,
            key="update",
        )
        == updated
    )
    with pytest.raises(ProviderError) as error:
        await agents.update(
            authorized, agent.ref, AgentPatch(name="oops"), expected=Revision(local=1), key="stale"
        )
    assert error.value.category == "conflict"
    archived = await agents.archive(authorized, agent.ref, key="archive")
    assert await agents.archive(authorized, agent.ref, key="archive") == archived
    assert not (await agents.list(authorized, filters=AgentFilter(), page=PageRequest())).data
    assert (await agents.retrieve(authorized, agent.ref)).archived_at is not None
    receipt = await agents.delete(authorized, agent.ref, key="delete")
    assert receipt.deleted == (agent.ref,)
    assert (
        await SelfHostedAgents(db_session_factory).delete(authorized, agent.ref, key="delete")
        == receipt
    )
    with pytest.raises(ProviderError):
        await agents.retrieve(authorized, agent.ref)


async def test_pagination_filters_and_environment_update(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    agents = SelfHostedAgents(db_session_factory)
    for name in ("one", "two", "three"):
        await agents.create(authorized, agent_spec(name), key=name)
    first = await agents.list(authorized, filters=AgentFilter(), page=PageRequest(limit=2))
    second = await agents.list(
        authorized, filters=AgentFilter(), page=PageRequest(limit=2, cursor=first.next_cursor)
    )
    assert first.has_more and not second.has_more
    assert len({a.ref.id for a in (*first.data, *second.data)}) == 3
    assert (
        len(
            (
                await agents.list(authorized, filters=AgentFilter(name="two"), page=PageRequest())
            ).data
        )
        == 1
    )
    assert not (
        await agents.list(
            authorized,
            filters=AgentFilter(created_after=datetime(2100, 1, 1, tzinfo=UTC)),
            page=PageRequest(),
        )
    ).data
    envs = SelfHostedEnvironments(db_session_factory)
    env = await envs.create(authorized, environment_spec(), key="env")
    changed = await envs.update(
        authorized, env.ref, EnvironmentPatch(name="renamed"), expected=env.revision, key="rename"
    )
    assert changed.spec.native_config == env.spec.native_config
    assert (await envs.resolve(authorized, "renamed")).ref == env.ref
    assert (
        await envs.list(authorized, filters=EnvironmentFilter(name="renamed"), page=PageRequest())
    ).data == (changed,)


@pytest.mark.parametrize(
    "config",
    [
        {"harness_url": "https://user:secret@example.com", "auth_ref": "TOKEN"},
        {"harness_url": "https://example.com?token=secret", "auth_ref": "TOKEN"},
        {"harness_url": "https://example.com", "auth_ref": "Bearer secret"},
    ],
)
def test_harness_rejects_inline_credentials(config: dict[str, str]) -> None:
    with pytest.raises(ValueError):
        HarnessConfig.model_validate(config)


async def test_concurrent_retries_commit_one_resource(db_committing_engine):
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    authorized = scope(str(tenant.id), str(account.id))
    agents = SelfHostedAgents(sessions)
    results = await asyncio.gather(
        *(agents.create(authorized, agent_spec(), key="same-operation") for _ in range(4))
    )
    assert len({result.ref.id for result in results}) == 1
    assert len((await agents.list(authorized, filters=AgentFilter(), page=PageRequest())).data) == 1


@pytest.mark.parametrize(
    "extra",
    [
        {},
        {"agent_name": "daimon"},
        {"project_endpoint": "https://foundry.example/api/projects/test"},
        {"agent_name": "../other", "project_endpoint": "https://foundry.example"},
        {"agent_name": "daimon", "project_endpoint": "https://user:secret@foundry.example"},
    ],
)
def test_foundry_transport_requires_safe_routing(extra):
    with pytest.raises(ValueError):
        HarnessConfig.model_validate(
            {
                "harness_url": "https://harness.example",
                "auth_ref": "api://audience",
                "auth_mode": "entra",
                "transport": "foundry_invocations",
                **extra,
            }
        )


def test_foundry_transport_retains_project_and_agent():
    config = HarnessConfig(
        harness_url="https://harness.example",
        auth_mode="entra",
        auth_ref="api://audience",
        transport="foundry_invocations",
        agent_name="daimon",
        project_endpoint="https://foundry.example/api/projects/test",
    )
    assert HarnessConfig.model_validate(config.model_dump()) == config
    assert config.transport == "foundry_invocations"
    assert (
        HarnessConfig(harness_url="http://localhost:8080", auth_ref="HARNESS_TOKEN").transport
        == "direct"
    )


async def test_receipts_are_reference_only_owned_and_separate_by_account_and_kind(
    db_session, db_session_factory
):
    from daimon.core._models import SelfHostedResourceOperation
    from sqlalchemy import select

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    agents = SelfHostedAgents(db_session_factory)
    agent = await agents.create(authorized, agent_spec(), key="same-key")
    env = await SelfHostedEnvironments(db_session_factory).create(
        authorized, environment_spec(), key="same-key"
    )
    with pytest.raises(ScopeViolation):
        await agents.create(
            authorized.model_copy(update={"principal_id": "other-principal"}),
            agent_spec(),
            key="same-key",
        )
    other_row = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    other_account = authorized.model_copy(
        update={"account_id": str(other_row.id), "principal_id": "other-principal"}
    )
    other = await agents.create(other_account, agent_spec("other"), key="same-key")
    assert len({agent.ref.id, env.ref.id, other.ref.id}) == 3
    async with db_session_factory() as db:
        receipts = list(await db.scalars(select(SelfHostedResourceOperation)))
        assert len(receipts) == 3
        assert all(set(receipt.result) == {"ref", "revision"} for receipt in receipts)
        assert all(receipt.expires_at > receipt.created_at for receipt in receipts)
        assert {receipt.principal_id for receipt in receipts} == {"operator", "other-principal"}


async def test_deleted_create_replay_fails_and_archived_names_can_be_reused(
    db_session, db_session_factory
):
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    agents = SelfHostedAgents(db_session_factory)
    old = await agents.create(authorized, agent_spec(), key="create")
    await agents.archive(authorized, old.ref, key="archive")
    for name in (old.ref.id, old.spec.name):
        with pytest.raises(ProviderError) as error:
            await agents.resolve(authorized, name)
        assert error.value.category == "not_found"
    new = await agents.create(authorized, agent_spec(), key="replacement")
    assert new.ref.id != old.ref.id
    assert (await agents.resolve(authorized, old.spec.name)).ref == new.ref
    assert (await agents.retrieve(authorized, old.ref)).archived_at is not None
    await agents.delete(authorized, new.ref, key="delete")
    with pytest.raises(ProviderError) as error:
        await agents.create(authorized, agent_spec(), key="replacement")
    assert error.value.category == "not_found"


async def test_explicit_null_patches_clear_optional_fields(db_session, db_session_factory):
    from daimon.core._models import SelfHostedAgentRecord

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    agents = SelfHostedAgents(db_session_factory)
    agent = await agents.create(authorized, agent_spec(), key="agent")
    # Simulate a record from before the v1 extension allowlist. Clearing it
    # must remove the stored data rather than preserve an unvalidated payload.
    row = await db_session.get(SelfHostedAgentRecord, agent.ref.id)
    assert row is not None
    row.spec = {
        **row.spec,
        "extensions": [
            {"namespace": "selfhosted.legacy", "version": 1, "value": {"mode": "legacy"}}
        ],
    }
    await db_session.commit()
    cleared = await agents.update(
        authorized,
        agent.ref,
        AgentPatch(metadata=None, extensions=None, system=None, skills=None),
        expected=agent.revision,
        key="clear",
    )
    assert cleared.spec.metadata is None and cleared.spec.extensions is None
    assert cleared.spec.system is None and cleared.spec.skills is None
    assert cleared.spec.mcp_servers == agent.spec.mcp_servers
    envs = SelfHostedEnvironments(db_session_factory)
    env_spec = EnvironmentSpec.model_validate(
        {**environment_spec().model_dump(), "metadata": {"note": "keep"}, "description": "clear"}
    )
    env = await envs.create(authorized, env_spec, key="env")
    env = await envs.update(
        authorized,
        env.ref,
        EnvironmentPatch(metadata=None, description=None),
        expected=env.revision,
        key="clear",
    )
    assert env.spec.metadata is None and env.spec.description is None
    assert env.spec.native_config == env_spec.native_config


async def test_receipt_ttl_prunes_idle_and_active_tenants(db_session, db_session_factory):
    from datetime import timedelta

    from daimon.core._models import SelfHostedResourceOperation
    from daimon.core.stores.selfhosted_resources import cleanup_expired_receipts
    from sqlalchemy import select, update

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    agents = SelfHostedAgents(db_session_factory)
    await agents.create(authorized, agent_spec(), key="expired")
    async with db_session_factory.begin() as db:
        await db.execute(
            update(SelfHostedResourceOperation).values(
                expires_at=datetime.now(UTC) - timedelta(days=1)
            )
        )
    assert await cleanup_expired_receipts(db_session_factory) == 1
    await agents.create(authorized, agent_spec("after-expiry"), key="expired")
    async with db_session_factory.begin() as db:
        await db.execute(
            update(SelfHostedResourceOperation).values(
                expires_at=datetime.now(UTC) - timedelta(days=1)
            )
        )
    await agents.create(authorized, agent_spec("prunes-on-write"), key="new")
    async with db_session_factory() as db:
        receipts = list(await db.scalars(select(SelfHostedResourceOperation)))
        assert len(receipts) == 1 and receipts[0].key == "new"


async def test_bad_input_uses_mux_errors_and_does_not_write_receipts(
    db_session, db_session_factory
):
    from daimon.core._models import SelfHostedResourceOperation
    from sqlalchemy import func, select

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    agents = SelfHostedAgents(db_session_factory)
    for name in ("", "sh_reserved"):
        with pytest.raises(ProviderError) as error:
            await agents.create(authorized, agent_spec(name), key="invalid")
        assert error.value.category == "invalid_request"
    with pytest.raises(ScopeViolation):
        await agents.create(
            authorized.model_copy(update={"tenant_id": "invalid"}), agent_spec(), key="invalid"
        )
    with pytest.raises(ProviderError) as error:
        await agents.create(
            authorized.model_copy(update={"tenant_id": str(uuid4())}), agent_spec(), key="unknown"
        )
    assert error.value.category == "not_found"
    secret_spec = AgentSpec.model_validate(
        {**agent_spec().model_dump(), "metadata": {"api_key": "opaque-value"}}
    )
    with pytest.raises(ProviderError) as error:
        await agents.create(authorized, secret_spec, key="secret")
    assert error.value.category == "invalid_request"
    async with db_session_factory() as db:
        assert await db.scalar(select(func.count()).select_from(SelfHostedResourceOperation)) == 0
    agent = await agents.create(authorized, agent_spec(), key="valid")
    for patch in (
        AgentPatch(name="sh_reserved"),
        AgentPatch(name=None),
        AgentPatch(metadata={"api_key": "opaque-value"}),
    ):
        with pytest.raises(ProviderError) as error:
            await agents.update(
                authorized, agent.ref, patch, expected=agent.revision, key="invalid-patch"
            )
        assert error.value.category == "invalid_request"
    assert await agents.retrieve(authorized, agent.ref) == agent


@pytest.mark.parametrize("purge_first", [True, False])
async def test_account_erasure_serializes_resource_writes(
    db_committing_engine, monkeypatch, purge_first
):
    from daimon.core._models import Account, SelfHostedResourceOperation
    from daimon.core.purge import purge_account
    from daimon.core.stores import privacy_session_deletes, selfhosted_resources
    from sqlalchemy import func, select

    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    authorized = scope(str(tenant.id), str(account.id).upper())
    agents = SelfHostedAgents(sessions)
    held, release, waiting = asyncio.Event(), asyncio.Event(), asyncio.Event()
    waiter_pid = None
    real_lock = privacy_session_deletes.lock_account

    async def hold_lock(session, *, account_id):
        await real_lock(session, account_id=account_id)
        held.set()
        await release.wait()

    async def wait_for_lock(session, *, account_id):
        nonlocal waiter_pid
        waiter_pid = await session.scalar(select(func.pg_backend_pid()))
        waiting.set()
        await real_lock(session, account_id=account_id)

    monkeypatch.setattr(
        privacy_session_deletes, "lock_account", hold_lock if purge_first else wait_for_lock
    )
    monkeypatch.setattr(
        selfhosted_resources, "lock_account", wait_for_lock if purge_first else hold_lock
    )

    async def write():
        return await agents.create(authorized, agent_spec(), key="concurrent")

    async def erase():
        return await purge_account(doors=(), confirmation=None, sm=sessions, account_id=account.id)

    first = asyncio.create_task(erase() if purge_first else write())
    second = None
    try:
        async with asyncio.timeout(10):
            await held.wait()
            second = asyncio.create_task(write() if purge_first else erase())
            await waiting.wait()
            async with sessions() as db:
                while not await db.scalar(
                    select(func.cardinality(func.pg_blocking_pids(waiter_pid)))
                ):
                    await asyncio.sleep(0.01)
        release.set()
        await first
        if purge_first:
            with pytest.raises(ScopeViolation, match="account no longer exists"):
                await second
        else:
            await second
        async with sessions() as db:
            assert await db.get(Account, account.id) is None
            assert (
                await db.scalar(
                    select(func.count())
                    .select_from(SelfHostedResourceOperation)
                    .where(SelfHostedResourceOperation.account_id == str(account.id))
                )
                == 0
            )
        with pytest.raises(ScopeViolation, match="account no longer exists"):
            await agents.create(authorized, agent_spec("after-erasure"), key="late")
    finally:
        release.set()
        for task in (first, second):
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *(task for task in (first, second) if task is not None), return_exceptions=True
        )


@pytest.mark.parametrize("operation", ["start", "platform", "cli", "account", "direct"])
async def test_tenant_capture_takes_every_account_fence_before_tenant_update(
    db_clean, db_committing_engine, monkeypatch, operation
):
    from uuid import UUID

    from daimon.core._models import (
        Account,
        CliPrincipal,
        ErasureWork,
        PlatformPrincipal,
        SelfHostedAgentRecord,
        Tenant,
    )
    from daimon.core.stores import erasure_work, tenant_erasure, tenant_retirement, tenants
    from daimon.testing.factories import (
        make_cli_principal,
        make_erasure_receiver,
        make_platform_principal,
    )
    from sqlalchemy import select, text, update

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    prefix = {"start": 10, "platform": 20, "cli": 30, "account": 40, "direct": 50}[operation]
    home_id, foreign_low, foreign_high = (UUID(int=prefix + index) for index in (1, 2, 3))
    expected_ids = {
        "start": [home_id, foreign_low, foreign_high],
        "platform": [foreign_low, foreign_high],
        "cli": [foreign_low, foreign_high],
        "account": [foreign_low, foreign_high],
        "direct": [home_id, foreign_low, foreign_high],
    }[operation]
    async with sm.begin() as writer:
        target = await make_tenant(writer, id=UUID(int=(prefix + 1) << 96), workspace_id="1")
        await make_tenant(writer, id=UUID(int=(prefix + 2) << 96), workspace_id="2")
        surviving = await make_tenant(writer, id=UUID(int=(prefix + 3) << 96), workspace_id="3")
        owners = []
        for account_id in (foreign_high, foreign_low):
            owners.append(
                await make_account(
                    writer, id=account_id, tenant=target if operation == "account" else surviving
                )
            )
        if operation in ("start", "direct"):
            await make_account(writer, id=home_id, tenant=target)
        for owner in owners:
            if operation in ("start", "platform", "direct") and (
                operation == "platform" or owner.id == foreign_high
            ):
                await make_platform_principal(
                    writer,
                    tenant=target,
                    account=owner,
                    platform=target.platform,
                    external_id=f"user-{owner.id.int}",
                )
            elif operation != "account":
                await make_cli_principal(
                    writer, tenant=target, account=owner, os_user=f"user-{owner.id.int}"
                )

    writer_ready, release_writer, final_fence = asyncio.Event(), asyncio.Event(), asyncio.Event()
    probe_writer, writer_probed, continue_capture = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    attempted = []
    tenant_updates = []
    writer_pid = None
    real_fence = tenant_erasure.lock_account
    real_tenant_lock = tenant_erasure.lock_lifecycle_tenant

    class ResourceWriter(AsyncSession):
        async def scalar(self, statement, *args, **kwargs):
            nonlocal writer_pid
            sql = str(statement)
            if "FROM tenants" in sql and "tenants.archived_at IS NULL" in sql:
                writer_pid = await super().scalar(text("SELECT pg_backend_pid()"))
                writer_ready.set()
                await probe_writer.wait()
                locked = await self.execute(
                    select(Tenant.id)
                    .where(Tenant.id == target.id)
                    .with_for_update(read=True, key_share=True, nowait=True)
                )
                assert locked.scalar_one() == target.id, "the resource writer can take tenant K"
                writer_probed.set()
                await release_writer.wait()
            return await super().scalar(statement, *args, **kwargs)

    async def privacy_fence(session, *, account_id):
        attempted.append(account_id)
        if account_id == foreign_high:
            assert attempted == expected_ids, "the full ascending fence list precedes tenant U"
            assert tenant_updates == [], "tenant U has not been submitted before the blocked fence"
            assert await session.scalar(text("SELECT pg_backend_pid()")) != writer_pid
            final_fence.set()
        await real_fence(session, account_id=account_id)
        if account_id == foreign_high:
            await continue_capture.wait()

    async def tenant_lock(session, **kwargs):
        assert attempted == expected_ids, (
            "the complete ascending privacy fence list precedes tenant U"
        )
        tenant_updates.append(kwargs["tenant_id"])
        return await real_tenant_lock(session, **kwargs)

    resources = SelfHostedAgents(
        async_sessionmaker(db_committing_engine, class_=ResourceWriter, expire_on_commit=False)
    )
    authorized = scope(str(target.id), str(foreign_high))
    doors = (make_erasure_receiver(),)
    archive = datetime(2026, 1, 1, tzinfo=UTC)
    identity_table = {
        "platform": PlatformPrincipal.__table__,
        "cli": CliPrincipal.__table__,
        "account": Account.__table__,
    }.get(operation)

    async def write_resource():
        try:
            return await resources.create(authorized, agent_spec(), key="concurrent")
        except ProviderError as error:
            return error

    async def capture():
        async with sm.begin() as session:
            if operation == "start":
                return await tenant_retirement.begin_retirement(
                    session, tenant_id=target.id, doors=doors
                )
            if operation == "direct":
                return await tenants.delete_tenant(session, tenant_id=target.id, doors=doors)
            assert identity_table is not None
            return await tenant_retirement.purge_batch(
                session, start=start, table=identity_table, limit=2, doors=doors
            )

    monkeypatch.setattr(tenant_erasure, "lock_account", privacy_fence)
    monkeypatch.setattr(tenant_erasure, "lock_lifecycle_tenant", tenant_lock)
    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
        writing = tasks.create_task(write_resource())
        await writer_ready.wait()
        if identity_table is not None:
            async with sm.begin() as preparatory:
                assert await preparatory.scalar(text("SELECT pg_backend_pid()")) != writer_pid
                await preparatory.execute(
                    update(Tenant).where(Tenant.id == target.id).values(archived_at=archive)
                )
                prepared = await tenants.read_tenant_target(preparatory, tenant_id=target.id)
            assert prepared is not None
            start = tenant_retirement.RetirementStart(prepared, "discord:1", archive)
        capturing = tasks.create_task(capture())
        await final_fence.wait()
        probe_writer.set()
        await writer_probed.wait()
        release_writer.set()
        resource = await writing
        if identity_table is None:
            assert not isinstance(resource, ProviderError), "the live resource write commits"
            async with sm() as observer:
                assert await observer.scalar(select(SelfHostedAgentRecord.tenant_id)) == target.id
        else:
            assert isinstance(resource, ProviderError) and resource.category == "not_found", (
                "the writer sees the preparatory archive after its successful K probe"
            )
        continue_capture.set()

    assert tenant_updates and all(tenant_id == target.id for tenant_id in tenant_updates)
    async with sm() as observer:
        row = await tenants.get_tenant(observer, target.id)
        if operation == "start":
            assert isinstance(capturing.result(), tenant_retirement.RetirementStart)
            assert row is not None and row.archived_at is not None and row.retired_at is None
        elif operation == "direct":
            assert capturing.result() is None
            assert row is None
            assert await observer.scalar(select(SelfHostedAgentRecord.tenant_id)) is None
        else:
            assert row is not None and row.archived_at == archive
            assert capturing.result() == 2
            assert (
                await observer.scalar(
                    select(identity_table.c.id).where(identity_table.c.tenant_id == target.id)
                )
                is None
            )
        work = tuple(
            await observer.execute(
                select(
                    ErasureWork.account_id,
                    ErasureWork.workspace,
                    ErasureWork.server,
                    ErasureWork.issuer,
                    ErasureWork.origin,
                    ErasureWork.op,
                ).order_by(ErasureWork.account_id)
            )
        )
        assert work == tuple(
            (account_id, "discord:1", "records", "daimon", "https://records.example:443", "preview")
            for account_id in expected_ids
        ), "capture records the selected parents for the requested workspace"
        assert len(await erasure_work.pending_ids(observer)) == {"account": 2, "direct": 1}.get(
            operation, 0
        )


@pytest.mark.parametrize(
    "requirement",
    [
        "pkg @ https://user:opaque-value@packages.example/pkg.whl",
        "--extra-index-url https://packages.example/simple?token=opaque-value",
        "pkg @ git+https://user:opaque-value@git.example/repo.git",
    ],
)
async def test_package_credentials_never_reach_resources_or_retry_receipts(
    db_session, db_session_factory, requirement
):
    from daimon.core._models import SelfHostedEnvironmentRecord, SelfHostedResourceOperation
    from sqlalchemy import func, select

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    environments = SelfHostedEnvironments(db_session_factory)
    safe = environment_spec()
    unsafe = safe.model_copy(update={"packages": {"python": (requirement,)}})
    with pytest.raises(ProviderError) as error:
        await environments.create(authorized, unsafe, key="unsafe-create")
    assert error.value.category == "invalid_request"
    record = await environments.create(authorized, safe, key="safe-create")
    with pytest.raises(ProviderError) as error:
        await environments.update(
            authorized,
            record.ref,
            EnvironmentPatch(packages={"python": (requirement,)}),
            expected=record.revision,
            key="unsafe-update",
        )
    assert error.value.category == "invalid_request"
    assert await environments.retrieve(authorized, record.ref) == record
    async with db_session_factory() as db:
        assert await db.scalar(select(func.count()).select_from(SelfHostedEnvironmentRecord)) == 1
        assert await db.scalar(select(func.count()).select_from(SelfHostedResourceOperation)) == 1


@pytest.mark.parametrize("owner_save", ["system", "metadata", "same_skills"])
async def test_shared_agent_skill_attachments_keep_uploader_provenance(
    db_session_factory, tmp_path, owner_save
):
    from daimon.core.skills.ingest import bundle_from_files
    from daimon.core.stores.neutral_catalog import PostgresNeutralCatalog
    from daimon.core.turn.selfhosted_tools import load_turn_skill_bundles

    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db)
        alice = await make_account(db, tenant=tenant)
        bob = await make_account(db, tenant=tenant)
        other_tenant = await make_tenant(db)
        outsider = await make_account(db, tenant=other_tenant)
    alice_scope = scope(str(tenant.id), str(alice.id)).model_copy(update={"principal_id": "alice"})
    bob_scope = scope(str(tenant.id), str(bob.id)).model_copy(update={"principal_id": "bob"})
    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant.id)
    )

    def bundle(text):
        return bundle_from_files(
            {"SKILL.md": f"---\nname: shared\ndescription: Shared context.\n---\n{text}".encode()}
        )

    original, private = bundle("Alice pinned"), bundle("Alice private")
    for id_, content in (("pinned", original), ("private", private)):
        await catalog.put_skill(
            alice_scope,
            skill_id=id_,
            version="v1",
            agent_name="shared",
            display_title=id_,
            bundle=content,
        )
    pinned, unpinned = SkillRef(id="pinned", version="v1"), SkillRef(id="private", version="v1")
    agents = SelfHostedAgents(db_session_factory)
    agent = await agents.create(
        alice_scope,
        AgentSpec(
            name="shared", model=ModelRef(provider="selfhosted", id="gpt-6-luna"), skills=(pinned,)
        ),
        key="alice-pins",
    )
    # A caller's same-named upload must not replace the attachment's bytes.
    await catalog.put_skill(
        bob_scope,
        skill_id="pinned",
        version="v1",
        agent_name="shared",
        display_title="pinned",
        bundle=bundle("Bob copy"),
    )
    admitted = await SelfHostedAgents(db_session_factory).retrieve(bob_scope, agent.ref)
    assert await catalog.get_skill(bob_scope, "private", "v1") is None
    assert await catalog.get_agent_skill(bob_scope, admitted, unpinned) is None
    forged = admitted.model_copy(
        update={"spec": admitted.spec.model_copy(update={"skills": (pinned, unpinned)})}
    )
    assert await catalog.get_agent_skill(bob_scope, forged, unpinned) is None
    loaded = await load_turn_skill_bundles(
        tmp_path, (pinned, unpinned), scope=bob_scope, catalog=catalog, agent=admitted
    )
    assert loaded == {("pinned", "v1"): original}
    changed = await agents.update(
        bob_scope,
        agent.ref,
        AgentPatch(system="Another caller edits the prompt"),
        expected=agent.revision,
        key="bob-edits",
    )
    retained = await catalog.get_agent_skill(bob_scope, changed, pinned)
    assert retained is not None and retained.bundle == original
    with pytest.raises(ScopeViolation, match="revision changed"):
        await catalog.get_agent_skill(bob_scope, admitted, pinned)
    foreign = scope(str(other_tenant.id), str(outsider.id))
    with pytest.raises(ScopeViolation):
        await catalog.get_agent_skill(foreign, changed, pinned)
    # Bob names Alice's private version, but cannot authorize sharing it.
    changed = await agents.update(
        bob_scope,
        agent.ref,
        AgentPatch(skills=(pinned, unpinned)),
        expected=changed.revision,
        key="bob-adds-private-pin",
    )
    assert await catalog.get_agent_skill(bob_scope, changed, unpinned) is None
    owner_patch = {
        "system": AgentPatch(system="Alice edits only the prompt"),
        "metadata": AgentPatch(metadata={"note": "Alice saves"}),
        "same_skills": AgentPatch(skills=(pinned, unpinned)),
    }[owner_save]
    changed = await agents.update(
        alice_scope,
        agent.ref,
        owner_patch,
        expected=changed.revision,
        key="alice-unrelated-save",
    )
    assert await catalog.get_agent_skill(bob_scope, changed, unpinned) is None
    loaded = await load_turn_skill_bundles(
        tmp_path, (pinned, unpinned), scope=bob_scope, catalog=catalog, agent=changed
    )
    assert loaded == {("pinned", "v1"): original}

    # Alice must explicitly introduce the pin in her own edit to authorize it.
    changed = await agents.update(
        alice_scope,
        agent.ref,
        AgentPatch(skills=(pinned,)),
        expected=changed.revision,
        key="alice-removes-private-pin",
    )
    changed = await agents.update(
        alice_scope,
        agent.ref,
        AgentPatch(skills=(pinned, unpinned)),
        expected=changed.revision,
        key="alice-adds-private-pin",
    )
    authorized = await catalog.get_agent_skill(bob_scope, changed, unpinned)
    assert authorized is not None and authorized.bundle == private
    retained = await catalog.get_agent_skill(bob_scope, changed, pinned)
    assert retained is not None and retained.bundle == original
    removed = await agents.update(
        bob_scope, agent.ref, AgentPatch(skills=()), expected=changed.revision, key="remove-pin"
    )
    assert await catalog.get_agent_skill(bob_scope, removed, pinned) is None
    # Pinning an id alone cannot attach another account's private bundle.
    unrelated = await agents.create(
        bob_scope,
        AgentSpec(
            name="unrelated",
            model=ModelRef(provider="selfhosted", id="gpt-6-luna"),
            skills=(unpinned,),
        ),
        key="unowned-pin",
    )
    assert await catalog.get_agent_skill(bob_scope, unrelated, unpinned) is None


def owned_agent_spec(provider: str, name: str = "researcher") -> AgentSpec:
    return AgentSpec(
        name=name,
        model=ModelRef(provider=provider, id="model-a"),  # pyright: ignore[reportArgumentType]
        system="Research carefully.",
        skills=(SkillRef(id="analysis", version="3"),),
    )


@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_owned_agents_keep_every_revision_per_tenant(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    provider: str,
) -> None:
    """OpenAI and Gemini definitions get `dm_` ids and a readable version history."""
    tenant = await make_tenant(db_session)
    other = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    stranger = await make_account(db_session, tenant=other)
    await db_session.commit()
    owner = scope(str(tenant.id), str(account.id))
    agents = SelfHostedAgents(db_session_factory)
    created = await agents.create(owner, owned_agent_spec(provider), key="create")
    assert created.ref.id.startswith("dm_agent_"), f"owned agent id {created.ref.id}"
    updated = await agents.update(
        owner, created.ref, AgentPatch(system="Be brief."), expected=created.revision, key="u"
    )
    await agents.archive(owner, created.ref, key="archive")
    first = await agents.retrieve_version(owner, created.ref, 1)
    assert first.spec.system == "Research carefully.", f"version 1 spec {first.spec}"
    assert updated.revision.local == 2, f"update revision {updated.revision}"
    page = await agents.list_versions(owner, created.ref, page=PageRequest(limit=2))
    assert [item.revision.local for item in page.data] == [3, 2], f"newest first {page}"
    assert page.data[0].lifecycle == "archived", f"archive revision {page.data[0]}"
    rest = await agents.list_versions(
        owner, created.ref, page=PageRequest(limit=2, cursor=page.next_cursor)
    )
    assert [item.revision.local for item in rest.data] == [1], f"second page {rest}"
    assert await agents.owns(owner, created.ref.id), "archived records stay owned"
    foreign = scope(str(other.id), str(stranger.id))
    assert not await agents.owns(foreign, created.ref.id), "another tenant never owns it"
    with pytest.raises(ScopeViolation):
        await agents.retrieve_version(foreign, created.ref, 1)
    with pytest.raises(ProviderError) as missing:
        await agents.retrieve_version(owner, created.ref, 9)
    assert missing.value.category == "not_found", f"unknown version {missing.value}"


async def test_owned_environments_and_id_shaped_names(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Hosted environments need no harness; names may not look like record ids."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    owner = scope(str(tenant.id), str(account.id))
    environments = SelfHostedEnvironments(db_session_factory)
    hosted = await environments.create(
        owner, EnvironmentSpec(name="cloud", execution="hosted"), key="env"
    )
    assert hosted.ref.id.startswith("dm_env_"), f"hosted environment id {hosted.ref.id}"
    resolved = await environments.resolve(owner, hosted.ref.id)
    assert resolved.ref == hosted.ref, "dm_ ids resolve as ids, never names"
    with pytest.raises(ProviderError):
        await environments.create(
            owner, EnvironmentSpec(name="dm_env_fake", execution="hosted"), key="bad"
        )
    with pytest.raises(ProviderError):
        await SelfHostedAgents(db_session_factory).create(
            owner, owned_agent_spec("anthropic"), key="ma"
        )
