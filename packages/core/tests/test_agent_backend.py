"""Backend preferences use real policy, immutable revisions and scoped audit rows."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
import uuid
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any

import httpx
import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.agent_configuration import configuration_refusal
from daimon.core.authz import Subject
from daimon.core.backend_refusals import refusal_card
from daimon.core.channel_backend import (
    NO_CAPTURE,
    AgentBackendRefused,
    AgentBackendService,
    AgentSettings,
    BackendActor,
    BackendAgent,
    BackendUnsupported,
    CompatibilityItem,
    TenantBackendPolicy,
    ThreadBackend,
    check_backend,
    clear_channel_backend,
    compatibility_preview,
    copy_host_rule,
    current_agent_backend,
    current_backend,
    make_backend_service,
    resolve_turn_backend,
    set_channel_backend,
)
from daimon.core.config import TurnSettings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.selfhosted_models import allowlist_patterns
from daimon.core.stores import access_policy, mux_state, security_audit, thread_models
from daimon.core.stores.domain import HostRule
from daimon.testing.db import DatabasePreflight, require_owned_sessionmaker
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.migrations import load_migration
from mux.contracts.config import BackendConfig
from mux.contracts.ids import ChannelRef
from mux.state.store import ConfigRevisionConflict
from sqlalchemy import inspect, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


@pytest.fixture
async def owned(
    db_preflight: DatabasePreflight, db_committing_engine: AsyncEngine
) -> tuple[AgentBackendService, BackendAgent, BackendActor, async_sessionmaker[AsyncSession]]:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    require_owned_sessionmaker(sessions)
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
    agent = BackendAgent(
        tenant_id=tenant.id,
        agent_id=uuid.uuid4(),
        name="helper",
        configuration_digest="actual-config",
    )
    actor = BackendActor(tenant.id, account.id, Subject(is_admin=True))
    service = AgentBackendService(sessions, enabled=True)
    return service, agent, actor, sessions


async def _accept_origin(*_args: Any, **_kwargs: Any) -> None:
    """Stands in for the turn's origin check, which production always supplies."""


# Production resolves a switch only with an origin validator (the guard refuses without one).
resolve_validated = partial(resolve_turn_backend, validate_origin=_accept_origin)


async def enable(service: AgentBackendService, agent: BackendAgent, actor: BackendActor) -> None:
    policy = await service.tenant_policy(agent.tenant_id)
    await service.set_tenant_allowlist(
        agent.tenant_id, ("anthropic", "openai", "gemini"), policy.revision, actor
    )


def test_preview_reports_unknown_and_unsupported_from_profile_metadata() -> None:
    agent = BackendAgent(
        tenant_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        name="helper",
        configuration_digest="actual",
        shared_threads=True,
        skills=(
            CompatibilityItem(
                name="native-pin", requires=("skills_bundle",), providers=("anthropic",)
            ),
        ),
        mcps=(CompatibilityItem(name="private-server", requires=("vaults",)),),
        required_capabilities=("native_schedules", "workspace_export_import"),
    )
    policy = TenantBackendPolicy(tenant_id=agent.tenant_id, revision="policy")
    preview = compatibility_preview(
        agent, "gemini", policy, cost_line="Existing list price; turn maximum unknown"
    )
    assert not preview.allowed
    assert preview.unsupported_skills == ("native-pin",)
    assert preview.unsupported_mcps == ("private-server",)
    assert preview.unsupported_capabilities == ("native_schedules", "workspace_export_import")
    assert preview.shared_thread_limits == (), "Gemini runs shared threads, so no limit is shown"
    assert (
        preview.digest
        == compatibility_preview(agent, "gemini", policy, cost_line=preview.cost_line).digest
    )
    assert (
        preview.digest
        != compatibility_preview(
            agent.model_copy(update={"configuration_digest": "changed"}),
            "gemini",
            policy,
            cost_line=preview.cost_line,
        ).digest
    )
    assert (
        preview.digest
        != compatibility_preview(agent, "gemini", policy, cost_line="Changed rate").digest
    )
    assert (
        preview.digest
        != compatibility_preview(
            agent, "gemini", policy, setting_revision=1, cost_line=preview.cost_line
        ).digest
    )


def test_gemini_agent_effort_is_refused_at_save_and_not_carried() -> None:
    """A Gemini agent runs as its own named agent, which takes no effort: saving one is
    refused instead of failing every message, and a switch drops the level it carried."""
    agent = BackendAgent(
        tenant_id=uuid.uuid4(), agent_id=uuid.uuid4(), name="helper", configuration_digest="d"
    )
    policy = TenantBackendPolicy(tenant_id=agent.tenant_id, revision="policy")
    with pytest.raises(AgentBackendRefused) as refused:
        compatibility_preview(agent, "gemini", policy, settings=AgentSettings(effort="high"))
    assert refused.value.reason == "effort_not_offered", "the save names why"
    assert AgentSettings(effort="high").for_backend("gemini").effort is None, (
        "a switch to Gemini drops the carried level"
    )
    assert AgentSettings(effort="high").for_backend("openai").effort == "high", (
        "a provider that offers the level keeps it"
    )


async def test_default_and_disabled_resolution_perform_no_reads() -> None:
    class NoDatabase:
        def __getattr__(self, name: str) -> Any:
            raise AssertionError("disabled resolution accessed a database")

    channel = ChannelRef(tenant_id=str(uuid.uuid4()), platform="discord", channel_id="chan")
    assert await resolve_turn_backend(NoDatabase(), channel, "helper", enabled=False) == (
        None,
        False,
        "default",
    )
    assert await resolve_turn_backend(
        NoDatabase(), channel, "helper", enabled=True, retained_revision=0
    ) == (None, False, "default")


async def test_set_clear_revert_and_independent_audit_readback(owned) -> None:
    service, agent, actor, sessions = owned
    assert await service.current(agent) is None
    policy = await service.tenant_policy(agent.tenant_id)
    assert policy.enabled_backends == ("anthropic",)
    with pytest.raises(AgentBackendRefused, match="backend not allowed"):
        await service.set_backend(agent, "openai", 0, actor)
    await enable(service, agent, actor)
    await service.preview(agent, "openai")
    first = await service.set_backend(
        agent,
        "openai",
        0,
        actor,
    )
    second = await service.clear_backend(agent, 1, actor)
    third = await service.revert(agent, actor, expected_revision=2)
    assert [first.local, second.local, third.local] == [1, 2, 3]
    assert [first.backend, second.backend, third.backend] == ["openai", None, "openai"]
    assert await service.revision(agent, 1) == first
    async with sessions() as session:
        rows = await security_audit.list_events(session, tenant_id=agent.tenant_id)
    assert [r.operation for r in rows] == ["allowlist", "set", "clear", "revert"]
    assert [r.scope for r in rows[1:]] == [f"agent_backend:{agent.agent_id}:{n}" for n in (1, 2, 3)]
    assert all(r.account_id == actor.account_id for r in rows)


async def test_a_switch_holds_no_preview_and_checks_the_allowlist_when_saved(owned) -> None:
    service, agent, actor, sessions = owned
    await enable(service, agent, actor)
    await service.preview(agent, "openai")
    changed = agent.model_copy(update={"configuration_digest": "changed"})
    policy = await service.tenant_policy(agent.tenant_id)
    await service.set_tenant_allowlist(
        agent.tenant_id, ("anthropic", "gemini"), policy.revision, actor
    )
    with pytest.raises(AgentBackendRefused, match="backend not allowed"):
        await service.set_backend(changed, "openai", 0, actor)
    priced = AgentBackendService(sessions, enabled=True, cost_line=lambda a, b: "changed rate")
    assert (await priced.set_backend(changed, "gemini", 0, actor)).backend == "gemini"


async def test_foreign_tenant_and_account_refused(owned) -> None:
    service, agent, actor, sessions = owned
    async with sessions.begin() as session:
        foreign = await make_account(session)
    with pytest.raises(AgentBackendRefused, match="tenant mismatch"):
        await service.set_backend(
            agent, "anthropic", 0, replace(actor, tenant_id=foreign.tenant_id)
        )
    with pytest.raises(AgentBackendRefused, match="actor not found"):
        await service.set_backend(agent, "anthropic", 0, replace(actor, account_id=foreign.id))
    assert await service.current(agent) is None


async def test_concurrent_cas_has_one_winner_and_one_audit(owned) -> None:
    service, agent, actor, _ = owned
    results = await asyncio.gather(
        service.set_backend(agent, "anthropic", 0, actor),
        service.set_backend(agent, "anthropic", 0, actor),
        return_exceptions=True,
    )
    assert (
        sum(isinstance(r, AgentBackendRefused) and r.reason == "stale_revision" for r in results)
        == 1
    )
    assert (await service.current(agent)).local == 1
    assert len(await service.audit(agent.tenant_id)) == 1


async def test_audit_failure_rolls_back_setting(owned, monkeypatch) -> None:
    service, agent, actor, _ = owned

    async def unavailable(*args, **kwargs):
        raise RuntimeError("offline audit failure")

    monkeypatch.setattr(security_audit, "append_event", unavailable)
    with pytest.raises(RuntimeError, match="audit failure"):
        await service.set_backend(agent, "anthropic", 0, actor)
    assert await service.current(agent) is None


async def test_agent_effective_revisions_do_not_become_channel_overrides(owned) -> None:
    service, agent, actor, sessions = owned
    await enable(service, agent, actor)
    held = await service.set_backend(agent, "openai", 0, actor)
    channel = ChannelRef(tenant_id=str(agent.tenant_id), platform="discord", channel_id="chan")
    async with sessions.begin() as session:
        first, shared, source = await resolve_validated(session, channel, agent, enabled=True)
        assert first is not None and source == "agent" and not shared
    async with sessions.begin() as session:
        assert await current_backend(session, channel) is None
        repeated, _, _ = await resolve_validated(session, channel, agent, enabled=True)
        assert repeated == first
        put = partial(mux_state.put_config_revision, session, first, origin="agent")
        assert await put(agent_revision=held) == first
        retained = await mux_state.get_config_agent_revision(
            session, first, agent_id=agent.agent_id
        )
        assert retained == held, "the agent's revision is retained with its association"
        assert (
            await mux_state.put_agent_config_revision(session, first, retained=retained) == first
        ), "a host re-puts the agent's revision with its association"
        with pytest.raises(ConfigRevisionConflict):
            await mux_state.put_config_revision(session, first)
        assert await current_backend(session, channel) is None
    await service.set_backend(agent, "gemini", 1, actor)
    async with sessions.begin() as session:
        second, _, _ = await resolve_validated(session, channel, agent, enabled=True)
        assert second is not None and second.local > first.local
        assert (
            await resolve_validated(
                session, channel, agent, enabled=True, retained_revision=first.local
            )
        )[0] == first
        explicit = await set_channel_backend(session, channel, BackendConfig())
        assert explicit.local > second.local
        assert (await resolve_validated(session, channel, agent, enabled=True))[0] == explicit


async def test_a_conversation_revision_is_re_put_under_its_own_thread(owned) -> None:
    """A conversation's model choice is stored as `thread` and admitted as the agent's
    own; a host re-puts it under that thread, never as the agent's `[agent, local]`."""
    service, agent, actor, sessions = owned
    await enable(service, agent, actor)
    consent = await service.set_backend(agent, "openai", 0, actor)
    channel = ChannelRef(tenant_id=str(agent.tenant_id), platform="discord", channel_id="chan")
    async with sessions.begin() as session:
        await thread_models.put_thread_consent(
            session, platform="discord", thread_id="thread", revision=consent
        )
        revision, _, source = await resolve_validated(
            session, channel, agent, enabled=True, thread=ThreadBackend("thread", consent)
        )
        assert revision is not None and source == "agent", "it runs as the agent's own"
        assert await mux_state.config_origin(session, channel, revision.local) == "thread"
        retained = await mux_state.get_config_agent_revision(
            session, revision, agent_id=agent.agent_id
        )
        assert retained == consent, "the conversation's consent is retained"
        assert (
            await mux_state.put_agent_config_revision(session, revision, retained=retained)
            == revision
        ), "a host re-puts the conversation's revision with its thread"
        with pytest.raises(ConfigRevisionConflict):
            await mux_state.put_config_revision(
                session, revision, origin="agent", agent_revision=retained
            )


async def test_disallowed_retained_backend_is_refused_by_same_admission_gate(owned) -> None:
    service, agent, actor, sessions = owned
    await enable(service, agent, actor)
    await service.set_backend(agent, "openai", 0, actor)
    channel = ChannelRef(tenant_id=str(agent.tenant_id), platform="discord", channel_id="chan")
    async with sessions.begin() as session:
        revision, _, _ = await resolve_validated(session, channel, agent, enabled=True)
    assert revision is not None
    with pytest.raises(BackendUnsupported):
        check_backend(revision, enabled_backends=("anthropic",))


def test_factory_uses_existing_flags() -> None:
    assert make_backend_service(None, TurnSettings(), capture_source=NO_CAPTURE).enabled, (
        "on by default"
    )
    assert not make_backend_service(
        None, TurnSettings(channel_backends=False), capture_source=NO_CAPTURE
    ).enabled
    assert make_backend_service(
        None, TurnSettings(channel_backends=True), capture_source=NO_CAPTURE
    ).enabled


async def test_public_loader_uses_actual_scoped_sdk_projection_and_never_updates(owned) -> None:
    from daimon.core.channel_backend import load_backend_agent
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.testing.ma_models import ma_agent
    from mux.testing.drivers.anthropic.ma import list_response
    from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport

    _, agent, _, sessions = owned
    native = ma_agent(
        id="agent-owned", tenant_id=str(agent.tenant_id), name=agent.name, model="claude-opus-5-5"
    )
    payload = native.model_dump(mode="json")
    payload["metadata"]["daimon_name"] = agent.name
    trace = ScriptedTransport()
    trace.queue(ScriptedReply("GET", "/v1/agents", list_response([payload])))
    async with trace.client() as client:
        loaded = await load_backend_agent(
            client, sessions, tenant_id=agent.tenant_id, agent_name=agent.name
        )
    assert loaded.agent_id == derive_agent_uuid(
        tenant_id=agent.tenant_id, ma_agent_id="agent-owned"
    )
    assert loaded.model == "claude-opus-5-5" and loaded.configuration_digest
    assert [(r.method, r.path) for r in trace.requests] == [("GET", "/v1/agents")]
    assert not trace.violations and not trace.replies


async def test_audit_filters_before_pagination_and_unknown_accounts_are_not_accepted(owned) -> None:
    service, agent, actor, sessions = owned
    neighbor = agent.model_copy(update={"agent_id": uuid.uuid4(), "name": "neighbor"})
    await service.set_backend(neighbor, "anthropic", 0, actor)
    first = await service.set_backend(agent, "anthropic", 0, actor)
    rows = await service.audit(agent.tenant_id, agent_id=agent.agent_id, limit=1)
    assert len(rows) == 1 and rows[0].scope == f"agent_backend:{agent.agent_id}:{first.local}"
    assert await service.audit(uuid.uuid4(), agent_id=agent.agent_id) == ()
    with pytest.raises(AgentBackendRefused, match="actor not found"):
        await service.set_backend(agent, "anthropic", 1, replace(actor, account_id=uuid.uuid4()))


async def test_factory_preserves_actual_agent_model_and_unknown_native_rates(owned) -> None:
    _, agent, _, sessions = owned
    settings = TurnSettings(channel_backends=True)
    service = make_backend_service(sessions, settings, capture_source=NO_CAPTURE)
    opus = await service.preview(agent.model_copy(update={"model": "claude-opus-5-5"}), "anthropic")
    assert "claude-opus-5-5" in opus.cost_line
    assert "haiku" not in opus.cost_line.lower()
    native = await service.preview(agent, "openai")
    assert "unknown" in native.cost_line.lower() and "worst" in native.cost_line.lower()


async def test_default_revision_reput_does_not_become_override_or_hide_agent_setting(owned) -> None:
    from mux.contracts.config import ConfigRevision, resolve_default

    service, agent, actor, sessions = owned
    await enable(service, agent, actor)
    await service.set_backend(agent, "openai", 0, actor)
    channel = ChannelRef(
        tenant_id=str(agent.tenant_id), platform="discord", channel_id="default-pin"
    )
    default = ConfigRevision.create(channel, 0, resolve_default(None))
    async with sessions.begin() as session:
        await mux_state.put_config_revision(session, default)
        assert await current_backend(session, channel) is None
        assert await mux_state.latest_config_revision(session, channel) == default
        effective, _, source = await resolve_validated(session, channel, agent, enabled=True)
        assert effective is not None and source == "agent" and effective.backend == "openai"
    async with sessions() as session:
        assert await resolve_validated(
            session, channel, agent, enabled=True, retained_revision=0
        ) == (None, False, "default")


@pytest.fixture(scope="module")
def prior_reader():
    # Exact access_policy.py from the shared interface's parent commit.
    path = Path(__file__).parent / "fixtures/access_policy_prior.py"
    spec = importlib.util.spec_from_file_location("prior_access_policy_reader", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    yield module.TenantAccessPolicy
    del sys.modules[spec.name]


async def configure_nondefault(owned):
    service, agent, actor, sessions = owned
    restrictive = TenantAccessPolicy(
        invoker_user_ids=("member",),
        channel_rules={"restricted": ChannelRule(readers="inside", writers="none")},
        agent_rules={"helper": AgentRule(runs_in=("restricted",))},
    )
    async with sessions.begin() as session:
        await access_policy.set_access_policy(
            session, tenant_id=agent.tenant_id, policy=restrictive
        )
    async with sessions() as session:
        before = await session.scalar(
            text("SELECT policy::text FROM tenant_access_policies WHERE tenant_id=:tenant"),
            {"tenant": agent.tenant_id},
        )
    policy = await service.tenant_policy(agent.tenant_id)
    await service.set_tenant_allowlist(
        agent.tenant_id, ("anthropic", "openai", "gemini"), policy.revision, actor
    )
    return restrictive, before


async def assert_prior_read(sessions, tenant_id, prior_reader, restrictive, before):
    async with sessions() as session:
        payload, encoded = (
            await session.execute(
                text(
                    "SELECT policy, policy::text FROM tenant_access_policies WHERE tenant_id=:tenant"
                ),
                {"tenant": tenant_id},
            )
        ).one()
    assert "enabled_backends" not in payload
    assert encoded == before
    prior = prior_reader.model_validate(payload)
    assert prior.invoker_user_ids == restrictive.invoker_user_ids
    assert prior.channel_rules["restricted"].writers == "none"
    assert prior.agent_rules["helper"].runs_in == ("restricted",)
    return payload


async def test_rolling_prior_reader_accepts_real_nondefault_allowlist_write(owned, prior_reader):
    service, agent, _, sessions = owned
    restrictive, before = await configure_nondefault(owned)
    await assert_prior_read(sessions, agent.tenant_id, prior_reader, restrictive, before)
    async with sessions() as session:
        actual = await access_policy.load_access_policy(session, tenant_id=agent.tenant_id)
    assert actual.enabled_backends == ("anthropic", "openai", "gemini")
    assert actual.channel_rules == restrictive.channel_rules
    assert (
        await service.tenant_policy(agent.tenant_id)
    ).enabled_backends == actual.enabled_backends


@pytest.mark.fresh_schema
async def test_downgrade_prior_reader_accepts_real_nondefault_allowlist_write(owned, prior_reader):
    _, agent, _, sessions = owned
    restrictive, before = await configure_nondefault(owned)
    await assert_prior_read(sessions, agent.tenant_id, prior_reader, restrictive, before)
    path = Path(__file__).parents[1] / "alembic/versions/0091_agent_backend_settings.py"
    spec = importlib.util.spec_from_file_location("backend_settings_rollback", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    consent_path = path.with_name("0102_agent_backend_drop_consent.py")
    consent_spec = importlib.util.spec_from_file_location("backend_consent_restore", consent_path)
    assert consent_spec is not None and consent_spec.loader is not None
    consent_module = importlib.util.module_from_spec(consent_spec)
    consent_spec.loader.exec_module(consent_module)
    model_path = path.with_name("0118_agent_backend_model.py")
    model_spec = importlib.util.spec_from_file_location("backend_model_restore", model_path)
    assert model_spec is not None and model_spec.loader is not None
    model_module = importlib.util.module_from_spec(model_spec)
    model_spec.loader.exec_module(model_module)
    owner_path = path.with_name("0119_agent_owner_settings.py")
    owner_spec = importlib.util.spec_from_file_location("agent_owner_restore", owner_path)
    assert owner_spec is not None and owner_spec.loader is not None
    owner_module = importlib.util.module_from_spec(owner_spec)
    owner_spec.loader.exec_module(owner_module)
    effort_path = path.with_name("0198_agent_backend_effort.py")
    effort_spec = importlib.util.spec_from_file_location("agent_effort_restore", effort_path)
    assert effort_spec is not None and effort_spec.loader is not None
    effort_module = importlib.util.module_from_spec(effort_spec)
    effort_spec.loader.exec_module(effort_module)
    environment_path = path.with_name("0202_agent_backend_environment.py")
    environment_spec = importlib.util.spec_from_file_location(
        "agent_environment_restore", environment_path
    )
    assert environment_spec is not None and environment_spec.loader is not None
    environment_module = importlib.util.module_from_spec(environment_spec)
    environment_spec.loader.exec_module(environment_module)
    no_environment_path = path.with_name("0283_backend_no_environment.py")
    no_environment_spec = importlib.util.spec_from_file_location(
        "agent_no_environment_restore", no_environment_path
    )
    assert no_environment_spec is not None and no_environment_spec.loader is not None
    no_environment_module = importlib.util.module_from_spec(no_environment_spec)
    no_environment_spec.loader.exec_module(no_environment_module)
    hosts_module = load_migration("agent_hosts")
    async with sessions.begin() as session:
        connection = await session.connection()

        def downgrade(sync):
            with Operations.context(MigrationContext.configure(sync)):
                hosts_module.downgrade()
                no_environment_module.downgrade()
                environment_module.downgrade()
                effort_module.downgrade()
                owner_module.downgrade()
                model_module.downgrade()
                consent_module.downgrade()
                module.downgrade()
            schema = sync.scalar(text("SELECT current_schema()"))
            assert "enabled_backends" not in {
                c["name"]
                for c in inspect(sync).get_columns("tenant_access_policies", schema=schema)
            }

        await connection.run_sync(downgrade)
    try:
        await assert_prior_read(sessions, agent.tenant_id, prior_reader, restrictive, before)
    finally:
        async with sessions.begin() as session:
            connection = await session.connection()

            def upgrade(sync):
                with Operations.context(MigrationContext.configure(sync)):
                    module.upgrade()
                    consent_module.upgrade()
                    model_module.upgrade()
                    owner_module.upgrade()
                    effort_module.upgrade()
                    environment_module.upgrade()
                    no_environment_module.upgrade()
                    hosts_module.upgrade()

            await connection.run_sync(upgrade)
    async with sessions() as session:
        restored = await access_policy.load_access_policy(session, tenant_id=agent.tenant_id)
    assert restored.enabled_backends == ("anthropic",)
    assert restored.channel_rules == restrictive.channel_rules
    assert restored.agent_rules == restrictive.agent_rules


@pytest.mark.parametrize(
    "stored", [[], ["openai"], ["anthropic", "bogus"], ["anthropic", "anthropic"]]
)
async def test_invalid_allowlist_column_refuses_without_policy_fallback(owned, stored):
    _, agent, _, sessions = owned
    await configure_nondefault(owned)
    async with sessions.begin() as session:
        await session.execute(
            text(
                "UPDATE tenant_access_policies SET enabled_backends=CAST(:backends AS jsonb) WHERE tenant_id=:tenant"
            ),
            {"tenant": agent.tenant_id, "backends": json.dumps(stored)},
        )
    async with sessions() as session:
        with pytest.raises(access_policy.AccessPolicyUnreadable):
            await access_policy.load_access_policy(session, tenant_id=agent.tenant_id)


async def test_recreated_agent_resolves_by_scoped_identity_without_old_name_inheritance(owned):
    service, old, actor, sessions = owned
    await enable(service, old, actor)
    await service.set_backend(old, "openai", 0, actor)
    replacement = old.model_copy(update={"agent_id": uuid.uuid4()})
    channel = ChannelRef(tenant_id=str(old.tenant_id), platform="discord", channel_id="recreated")
    async with sessions.begin() as session:
        assert await resolve_validated(session, channel, replacement, enabled=True) == (
            None,
            False,
            "default",
        )
    await service.set_backend(replacement, "gemini", 0, actor)
    async with sessions.begin() as session:
        revision, _, source = await resolve_validated(session, channel, replacement, enabled=True)
        assert source == "agent" and revision.backend == "gemini"
        with pytest.raises(AgentBackendRefused, match="agent identity required"):
            await resolve_validated(session, channel, old.name, enabled=True)
        assert (
            await current_agent_backend(session, old.tenant_id, replacement.agent_id)
        ).agent_id == replacement.agent_id
    async with sessions.begin() as session:
        revision, _, source = await resolve_validated(session, channel, old, enabled=True)
        assert source == "agent" and revision.backend == "openai"


async def test_identity_lookup_retains_renamed_clear_and_ignores_same_name_replacement(owned):
    service, old, actor, sessions = owned
    await enable(service, old, actor)
    await service.set_backend(old, "openai", 0, actor)
    renamed = old.model_copy(update={"name": "renamed"})
    cleared = await service.clear_backend(renamed, 1, actor)
    replacement = old.model_copy(update={"agent_id": uuid.uuid4()})
    await service.set_backend(replacement, "gemini", 0, actor)
    channel = ChannelRef(tenant_id=str(old.tenant_id), platform="discord", channel_id="renamed")
    async with sessions.begin() as session:
        assert await current_agent_backend(session, old.tenant_id, old.agent_id) == cleared
        revision, _, source = await resolve_validated(session, channel, replacement, enabled=True)
        assert source == "agent" and revision.backend == "gemini"
        assert (await resolve_validated(session, channel, renamed, enabled=True))[2] == "default"


async def test_channel_clear_inherits_agent_without_losing_explicit_or_retained_overrides(owned):
    service, agent, actor, sessions = owned
    await enable(service, agent, actor)
    await service.set_backend(agent, "openai", 0, actor)
    channel = ChannelRef(tenant_id=str(agent.tenant_id), platform="discord", channel_id="clear")
    async with sessions.begin() as session:
        previous = await set_channel_backend(session, channel, BackendConfig())
        assert (await resolve_validated(session, channel, agent, enabled=True))[2] == "channel"
        cleared = await clear_channel_backend(session, channel)
        assert cleared.local > previous.local
        assert await current_backend(session, channel) == cleared
        assert await clear_channel_backend(session, channel) == cleared
        revision, _, source = await resolve_validated(session, channel, agent, enabled=True)
        assert source == "agent" and revision.backend == "openai"
        assert await mux_state.put_config_revision(session, cleared) == cleared
        assert await mux_state.config_origin(session, channel, cleared.local) == "channel_clear"
        retained, _, source = await resolve_validated(
            session, channel, agent, enabled=True, retained_revision=cleared.local
        )
        assert retained == cleared and source == "channel"
        explicit = await set_channel_backend(session, channel, BackendConfig())
        assert explicit.local > revision.local
        assert (await resolve_validated(session, channel, agent, enabled=True)) == (
            explicit,
            False,
            "channel",
        )
        assert await set_channel_backend(session, channel, BackendConfig()) == explicit
        assert (
            await resolve_validated(
                session, channel, agent, enabled=True, retained_revision=previous.local
            )
        )[0] == previous
        await clear_channel_backend(session, channel)
        assert (await resolve_validated(session, channel, agent, enabled=True))[2] == "agent"


async def test_channel_clear_without_agent_setting_keeps_default_and_sharing_history(owned):
    _, agent, _, sessions = owned
    channel = ChannelRef(tenant_id=str(agent.tenant_id), platform="discord", channel_id="history")
    async with sessions.begin() as session:
        shared = await set_channel_backend(session, channel, BackendConfig(thread_mode="shared"))
        cleared = await clear_channel_backend(session, channel)
        assert await resolve_validated(session, channel, agent, enabled=True) == (
            None,
            True,
            "default",
        )
        retained, _, source = await resolve_validated(
            session, channel, agent, enabled=True, retained_revision=shared.local
        )
        assert retained == shared and source == "channel"
        assert await mux_state.get_config_revision(session, channel, cleared.local) == cleared


async def test_concurrent_resolvers_share_read_fence_and_refuse_held_writer_before_io(owned):
    from daimon.core.session_fence_retry import FenceUnavailable

    _, agent, _, sessions = owned
    arrived = [asyncio.Event(), asyncio.Event()]
    release = asyncio.Event()

    async def reader(index):
        channel = ChannelRef(
            tenant_id=str(agent.tenant_id), platform="discord", channel_id=f"concurrent-{index}"
        )
        async with sessions.begin() as session:
            assert await resolve_validated(session, channel, agent, enabled=True) == (
                None,
                False,
                "default",
            )
            arrived[index].set()
            await release.wait()

    tasks = [asyncio.create_task(reader(index)) for index in range(2)]
    try:
        async with asyncio.timeout(10):
            await asyncio.gather(*(event.wait() for event in arrived))
    finally:
        release.set()
        await asyncio.gather(*tasks)
    channel = ChannelRef(tenant_id=str(agent.tenant_id), platform="discord", channel_id="writer")
    async with sessions.begin() as writer:
        await access_policy.lock_policy_writes_exclusive(writer, tenant_id=agent.tenant_id)
        async with sessions.begin() as reader_session:
            with pytest.raises(FenceUnavailable):
                await resolve_validated(reader_session, channel, agent, enabled=True)
    async with sessions.begin() as session:
        assert await resolve_validated(session, channel, agent, enabled=True) == (
            None,
            False,
            "default",
        )
        assert await mux_state.latest_config_revision(session, channel) is None


@pytest.mark.parametrize("replacement_backend", ["openai", "gemini"])
async def test_concurrent_materialization_settles_actual_postgres_conflict(
    owned, monkeypatch, replacement_backend
):
    service, first_agent, actor, sessions = owned
    await enable(service, first_agent, actor)
    await service.set_backend(first_agent, "openai", 0, actor)
    second_agent = first_agent.model_copy(update={"agent_id": uuid.uuid4(), "name": "other"})
    await service.set_backend(second_agent, replacement_backend, 0, actor)
    channel = ChannelRef(
        tenant_id=str(first_agent.tenant_id), platform="discord", channel_id="allocation"
    )
    original = mux_state.next_config_local
    candidates = []
    arrived = asyncio.Event()

    async def simultaneous_candidate(session, current_channel):
        candidate = await original(session, current_channel)
        if candidate == 1:
            candidates.append(candidate)
            if len(candidates) == 2:
                arrived.set()
            await arrived.wait()
        return candidate

    monkeypatch.setattr(mux_state, "next_config_local", simultaneous_candidate)

    async def resolve(agent):
        async with sessions.begin() as session:
            return await resolve_validated(session, channel, agent, enabled=True)

    async with asyncio.timeout(15):
        results = await asyncio.gather(resolve(first_agent), resolve(second_agent))
    assert candidates == [1, 1]
    assert [result[2] for result in results] == ["agent", "agent"]
    assert [result[0].backend for result in results] == ["openai", replacement_backend]
    # Each agent's switch keeps its own row, even when both picked the same.
    assert {result[0].local for result in results} == {1, 2}
    async with sessions() as session:
        for result in results:
            assert (
                await mux_state.get_config_revision(session, channel, result[0].local) == result[0]
            )
            assert await mux_state.config_origin(session, channel, result[0].local) == "agent"


async def test_name_only_and_foreign_identity_requests_refuse_before_database_reads():
    class NoDatabase:
        def __getattr__(self, name):
            raise AssertionError("identity refusal accessed a database")

    tenant_id = uuid.uuid4()
    channel = ChannelRef(tenant_id=str(tenant_id), platform="discord", channel_id="identity")
    with pytest.raises(AgentBackendRefused, match="agent identity required"):
        await resolve_turn_backend(NoDatabase(), channel, "helper", enabled=True)
    with pytest.raises(AgentBackendRefused, match="agent identity required"):
        await current_agent_backend(NoDatabase(), tenant_id, "helper")
    foreign = BackendAgent(
        tenant_id=uuid.uuid4(), agent_id=uuid.uuid4(), name="helper", configuration_digest="scoped"
    )
    with pytest.raises(AgentBackendRefused, match="tenant mismatch"):
        await resolve_turn_backend(NoDatabase(), channel, foreign, enabled=True)


async def test_clear_preview_uses_the_same_default_and_digest(owned):
    service, agent, _, _ = owned
    from mux.contracts.config import DEFAULT_BACKEND

    assert await service.preview(agent, None) == await service.preview(agent, DEFAULT_BACKEND)


async def test_scoped_source_reuse_projects_actual_sdk_retrieve_without_extra_request(owned):
    from daimon.core.channel_backend import load_backend_agent
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.testing.ma_models import ma_agent
    from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport

    _, agent, _, sessions = owned
    native = ma_agent(
        id="agent-owned", tenant_id=str(agent.tenant_id), name=agent.name, model="claude-opus-5-5"
    )
    payload = native.model_dump(mode="json")
    payload["metadata"]["daimon_name"] = agent.name
    trace = ScriptedTransport()
    trace.queue(ScriptedReply("GET", "/v1/agents/agent-owned", httpx.Response(200, json=payload)))
    async with trace.client() as client:
        actual = await client.beta.agents.retrieve("agent-owned")
        loaded = await load_backend_agent(
            client, sessions, tenant_id=agent.tenant_id, agent_name=agent.name, actual_agent=actual
        )
    assert loaded.agent_id == derive_agent_uuid(tenant_id=agent.tenant_id, ma_agent_id=actual.id)
    assert loaded.model == "claude-opus-5-5" and loaded.configuration_digest
    assert [(r.method, r.path) for r in trace.requests] == [("GET", "/v1/agents/agent-owned")]
    assert not trace.violations and not trace.replies


@pytest.mark.parametrize("invalid", ["foreign", "missing_tenant", "wrong_name", "archived"])
async def test_scoped_source_reuse_refuses_unbound_or_inactive_source_without_extra_request(
    owned, invalid
):
    from daimon.core.channel_backend import load_backend_agent
    from daimon.testing.ma_models import ma_agent
    from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport

    _, agent, _, sessions = owned
    payload = ma_agent(
        id="agent-owned", tenant_id=str(agent.tenant_id), name=agent.name
    ).model_dump(mode="json")
    payload["metadata"]["daimon_name"] = agent.name
    if invalid == "foreign":
        payload["metadata"]["daimon_tenant"] = str(uuid.uuid4())
    elif invalid == "missing_tenant":
        payload["metadata"].pop("daimon_tenant")
    elif invalid == "wrong_name":
        payload["metadata"]["daimon_name"] = "another"
    else:
        payload["archived_at"] = "2026-10-12T00:00:00Z"
    trace = ScriptedTransport()
    trace.queue(ScriptedReply("GET", "/v1/agents/agent-owned", httpx.Response(200, json=payload)))
    async with trace.client() as client:
        actual = await client.beta.agents.retrieve("agent-owned")
        with pytest.raises(AgentBackendRefused):
            await load_backend_agent(
                client,
                sessions,
                tenant_id=agent.tenant_id,
                agent_name=agent.name,
                actual_agent=actual,
            )
    assert [(r.method, r.path) for r in trace.requests] == [("GET", "/v1/agents/agent-owned")]
    assert not trace.violations and not trace.replies


async def test_retained_and_disabled_resolution_need_no_fabricated_source(owned):
    _, agent, _, sessions = owned
    channel = ChannelRef(tenant_id=str(agent.tenant_id), platform="discord", channel_id="no-source")
    async with sessions.begin() as session:
        retained = await set_channel_backend(session, channel, BackendConfig())
    async with sessions.begin() as session:
        assert await resolve_validated(session, channel, None, enabled=False) == (
            None,
            False,
            "default",
        )
        assert await resolve_validated(
            session, channel, None, enabled=True, retained_revision=0
        ) == (None, False, "default")
        result = await resolve_validated(
            session, channel, None, enabled=True, retained_revision=retained.local
        )
        assert result == (retained, False, "channel")
        with pytest.raises(AgentBackendRefused, match="agent identity required"):
            await resolve_validated(session, channel, None, enabled=True)


async def test_source_loader_retains_full_sdk_intent_without_serializing_it(owned):
    from daimon.core.channel_backend import load_backend_agent
    from daimon.testing.ma_models import ma_agent
    from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport

    _, prior, _, sessions = owned
    payload = ma_agent(
        id="agent-source", name=prior.name, tenant_id=str(prior.tenant_id)
    ).model_dump(mode="json")
    payload["system"] = "private source guidance"
    payload["skills"] = [{"type": "custom", "skill_id": "skill-original", "version": "17"}]
    payload["mcp_servers"] = [
        {"type": "url", "name": "source-server", "url": "https://mcp.example.test/source"}
    ]
    payload["tools"] = [
        {
            "type": "mcp_toolset",
            "mcp_server_name": "source-server",
            "default_config": {"enabled": True, "permission": "always_ask"},
        }
    ]
    transport = ScriptedTransport()
    transport.queue(
        ScriptedReply("GET", "/v1/agents/agent-source", httpx.Response(200, json=payload))
    )
    async with transport.client() as client:
        actual = await client.beta.agents.retrieve("agent-source")
        loaded = await load_backend_agent(
            client, sessions, tenant_id=prior.tenant_id, agent_name=prior.name, actual_agent=actual
        )
    assert loaded.source is not None
    assert loaded.source.native == actual.model_dump(mode="json", exclude_unset=True)
    assert loaded.source.spec.system == payload["system"]
    assert loaded.source.spec.skills[0].version == "17"
    assert loaded.source.spec.mcp_servers[0].url == payload["mcp_servers"][0]["url"]
    assert (
        loaded.source.spec.extensions[0].value["tools"][0]["default_config"]["permission"]
        == "always_ask"
    )
    assert loaded.source.ref.account_scope_id == "", "unknown native workspace is not invented"
    for output in (repr(loaded), loaded.model_dump_json()):
        assert (
            "private source guidance" not in output
            and "https://mcp.example.test/source" not in output
        )
    assert len(transport.requests) == 1 and not transport.violations


async def test_source_projection_missing_unused_sdk_date_keeps_existing_preview(owned):
    from daimon.core.channel_backend import load_backend_agent
    from daimon.testing.ma_models import ma_agent
    from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport

    _, prior, _, sessions = owned
    payload = ma_agent(
        id="agent-partial", name=prior.name, tenant_id=str(prior.tenant_id)
    ).model_dump(mode="json")
    payload["created_at"] = None
    transport = ScriptedTransport()
    transport.queue(
        ScriptedReply("GET", "/v1/agents/agent-partial", httpx.Response(200, json=payload))
    )
    async with transport.client() as client:
        actual = await client.beta.agents.retrieve("agent-partial")
        loaded = await load_backend_agent(
            client, sessions, tenant_id=prior.tenant_id, agent_name=prior.name, actual_agent=actual
        )
    assert loaded.configuration_digest and loaded.model == actual.model.id
    assert loaded.source is None, "partial preview cannot stand for a complete execution source"
    assert len(transport.requests) == 1 and not transport.violations


@pytest.mark.parametrize(
    "subject",
    [
        Subject(),
        Subject(is_admin=True, via_agent_key=True),
        Subject(platform_user_id="former-holder"),
    ],
)
async def test_non_admin_and_agent_key_refused_without_revision_or_audit(owned, subject) -> None:
    service, agent, actor, _ = owned
    with pytest.raises(AgentBackendRefused, match="admin required"):
        await service.set_backend(agent, "anthropic", 0, replace(actor, subject=subject))
    assert await service.current(agent) is None
    assert await service.audit(agent.tenant_id) == ()


async def _selfhosted_offer(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *models: str,
    default: str | None = None,
    environment_id: str | None = None,
    effort: tuple[str, ...] = (),
    price: Mapping[str, object] | None = None,
    hosts: Mapping[str, object] | None = None,
) -> str:
    """The tenant's harness setup offering `models` (fresh, with tools, free without a `price`;
    `effort` names the ones that take an effort, `hosts` lists who runs each); its environment."""
    from daimon.core._models import SelfHostedEnvironmentRecord
    from daimon.core.selfhosted_models import catalog_row
    from daimon.core.stores import selfhosted_catalog
    from daimon.core.stores.domain import SelfHostedSetupRow
    from mux.drivers.selfhosted.wire import ModelEntry

    now = datetime.now(UTC)
    async with sessions.begin() as session:
        if environment_id is None:
            environment_id = f"sh_env_{uuid.uuid4().hex[:8]}"
            session.add(
                SelfHostedEnvironmentRecord(
                    id=environment_id, tenant_id=tenant_id, name="default", spec={"name": "default"}
                )
            )
            await selfhosted_catalog.upsert_setup(
                session,
                SelfHostedSetupRow(
                    tenant_id=tenant_id,
                    environment_id=environment_id,
                    agent_id="sh_agent_a",
                    harness_origin="https://harness.example",
                    auth_ref="TOKEN",
                    default_model=default or models[0],
                ),
            )
        entries = (
            ModelEntry.model_validate(
                {
                    "id": model,
                    "provider": "gateway",
                    "name": model,
                    "supports": ["tools", "effort"] if model in effort else ["tools"],
                    "price": price or {"source": "free", "as_of": "2026-01-01T00:00:00Z"},
                    "hosts": (hosts or {}).get(model),
                }
            )
            for model in models
        )
        await selfhosted_catalog.replace_models(
            session,
            tenant_id=tenant_id,
            environment_id=environment_id,
            rows=[
                catalog_row(e, tenant_id=tenant_id, environment_id=environment_id, now=now)
                for e in entries
            ],
        )
    return environment_id


async def test_selfhosted_agent_selection_comes_from_the_tenants_offer(owned):
    """A self-hosted pick is checked against this tenant's offer, no model named stores the
    setup's default, and a stored pick the offer drops is refused at turn time."""
    from daimon.core.selfhosted_models import load_turn_setup
    from daimon.core.turn.errors import AdmissionDenied

    service, agent, actor, sessions = owned
    policy = await service.tenant_policy(agent.tenant_id)
    await service.set_tenant_allowlist(
        agent.tenant_id, ("anthropic", "selfhosted"), policy.revision, actor
    )
    with pytest.raises(AgentBackendRefused) as refused:
        await service.preview(agent, "selfhosted")
    assert refused.value.reason == "model_not_selectable", "no setup offers nothing"

    async with sessions.begin() as session:
        other = await make_tenant(session)
    await _selfhosted_offer(sessions, other.id, "gateway/theirs")
    environment = await _selfhosted_offer(
        sessions, agent.tenant_id, "gateway/a", "gateway/b", default="gateway/b"
    )
    for model in ("gateway/theirs", "gateway/c", "b"):
        with pytest.raises(AgentBackendRefused) as refused:
            await service.preview(agent, "selfhosted", model)
        assert refused.value.reason == "model_not_selectable", f"{model} is not offered here"
        with pytest.raises(AgentBackendRefused):
            await service.set_backend(agent, "selfhosted", 0, actor, model=model)

    preview = await service.preview(agent, "selfhosted")
    assert preview.allowed and preview.target_model == "gateway/b", "the setup's default"
    saved = await service.set_backend(agent, "selfhosted", 0, actor)
    assert (saved.backend, saved.model) == ("selfhosted", "gateway/b"), "the default is stored"
    picked = await service.set_backend(agent, "selfhosted", saved.local, actor, model="gateway/a")
    assert picked.model == "gateway/a"
    channel = ChannelRef(tenant_id=str(agent.tenant_id), platform="discord", channel_id="any")
    async with sessions.begin() as session:
        resolved, _, source = await resolve_validated(session, channel, agent, enabled=True)
    assert resolved is not None and source == "agent"
    assert (resolved.backend, resolved.model) == ("selfhosted", "gateway/a")

    # The harness stops offering it: the stored pick never runs, and nothing falls back.
    await _selfhosted_offer(sessions, agent.tenant_id, "gateway/b", environment_id=environment)
    async with sessions() as session:
        with pytest.raises(AdmissionDenied) as denied:
            await load_turn_setup(
                session,
                agent.tenant_id,
                "gateway/a",
                agent_id=None,
                settings=None,
                now=datetime.now(UTC),
            )
    assert denied.value.cause == "model_unavailable"


async def test_a_selfhosted_models_efforts_follow_its_catalog_entry(owned):
    """The three levels are offered only for a model that lists effort: a stated one is
    refused otherwise, a carried one is dropped, and another tenant's entry never counts."""
    service, agent, actor, sessions = owned
    policy = await service.tenant_policy(agent.tenant_id)
    await service.set_tenant_allowlist(
        agent.tenant_id, ("anthropic", "selfhosted"), policy.revision, actor
    )
    async with sessions.begin() as session:
        other = await make_tenant(session)
    await _selfhosted_offer(sessions, other.id, "gateway/a", "gateway/b", effort=("gateway/a",))
    await _selfhosted_offer(
        sessions, agent.tenant_id, "gateway/a", "gateway/b", effort=("gateway/b",)
    )
    tenant = agent.tenant_id
    assert await service.efforts(tenant, "selfhosted", "gateway/b") == ("low", "medium", "high")
    assert await service.efforts(tenant, "selfhosted", "gateway/a") == ()
    assert await service.efforts(tenant, "selfhosted", "gateway/theirs") == ()
    assert await service.efforts(other.id, "selfhosted", "gateway/a") == ("low", "medium", "high")

    high = AgentSettings(effort="high")
    with pytest.raises(AgentBackendRefused) as refused:
        await service.preview(agent, "selfhosted", "gateway/a", high)
    assert refused.value.reason == "effort_not_offered"
    with pytest.raises(AgentBackendRefused):
        await service.set_backend(agent, "selfhosted", 0, actor, model="gateway/a", settings=high)
    assert await service.current(agent) is None, "a refusal changes nothing"
    assert (await service.preview(agent, "selfhosted", "gateway/b", high)).allowed

    saved = await service.set_backend(
        agent, "selfhosted", 0, actor, model="gateway/b", settings=high
    )
    assert saved.effort == "high"
    moved = await service.set_backend(agent, "selfhosted", saved.local, actor, model="gateway/a")
    assert moved.effort is None, "an effort carried to a model without one is dropped"
    with pytest.raises(AgentBackendRefused) as refused:
        await service.set_settings(agent, high, moved.local, actor)
    assert refused.value.reason == "effort_not_offered"


async def test_a_conversation_effort_on_a_selfhosted_agent_follows_its_model(owned):
    from daimon.core.thread_models import ThreadModelRefused, choose_thread_model, thread_backend

    service, agent, actor, sessions = owned
    policy = await service.tenant_policy(agent.tenant_id)
    await service.set_tenant_allowlist(
        agent.tenant_id, ("anthropic", "selfhosted"), policy.revision, actor
    )
    await _selfhosted_offer(
        sessions, agent.tenant_id, "gateway/a", "gateway/b", effort=("gateway/b",)
    )
    pick = {"tenant_id": agent.tenant_id, "platform": "discord", "thread_id": "T1"}
    with pytest.raises(ThreadModelRefused, match="don't take an effort"):
        await choose_thread_model(
            sessions, effort="low", agent_provider="selfhosted", agent_model="gateway/a", **pick
        )
    kept = await choose_thread_model(
        sessions, effort="low", agent_provider="selfhosted", agent_model="gateway/b", **pick
    )
    assert kept.effort == "low"

    async def _local(service: AgentBackendService, agent: BackendAgent) -> int:
        current = await service.current(agent)
        return current.local if current else 0

    async def own_run(model: str) -> str | None:
        await service.set_backend(
            agent, "selfhosted", await _local(service, agent), actor, model=model
        )
        async with sessions() as session:
            found = await thread_backend(
                session,
                tenant_id=agent.tenant_id,
                platform="discord",
                conversation_id="T1",
                agent_id=agent.agent_id,
                daimon_record=False,
            )
        return found.consent.effort if found is not None and found.consent else None

    assert await own_run("gateway/b") == "low", "the conversation's effort runs"
    assert await own_run("gateway/a") is None, "a model without effort runs without one"


@pytest.mark.parametrize("model", [None, "bad id"])
async def test_legacy_selfhosted_agent_revision_cannot_materialize(owned, model):
    """A revision stored before models came from the offer (no model, or no valid id) is
    refused; clearing it leaves no self-hosted preference."""
    from daimon.core.stores import agent_backends

    service, agent, actor, sessions = owned
    channel = ChannelRef(tenant_id=str(agent.tenant_id), platform="discord", channel_id="channel")
    async with sessions.begin() as db:
        await agent_backends.put_revision(
            db,
            tenant_id=agent.tenant_id,
            agent_id=agent.agent_id,
            local=1,
            backend="selfhosted",
            digest="legacy",
            previous_local=None,
            agent_name=agent.name,
            preview_digest="legacy",
            model=model,
        )
        assert await agent_backends.has_backend_preference_by_name(
            db, tenant_id=agent.tenant_id, agent_name=agent.name, backend="selfhosted"
        )
        with pytest.raises(AgentBackendRefused) as refused:
            await resolve_validated(db, channel, agent, enabled=True)
        assert refused.value.reason == "model_not_selectable"
        assert await mux_state.latest_config_revision(db, channel) is None
        await agent_backends.put_revision(
            db,
            tenant_id=agent.tenant_id,
            agent_id=agent.agent_id,
            local=2,
            backend=None,
            digest="clear",
            previous_local=1,
            agent_name=agent.name,
            preview_digest="clear",
        )
        assert not await agent_backends.has_backend_preference_by_name(
            db, tenant_id=agent.tenant_id, agent_name=agent.name, backend="selfhosted"
        )


async def test_a_picked_model_is_stored_previewed_reverted_and_resolved(owned) -> None:
    from daimon.core.channel_backend import agent_selection, picked_model, resolve_agent_backend

    service, agent, actor, sessions = owned
    await enable(service, agent, actor)
    default = await service.preview(agent, "gemini")
    argon = await service.preview(agent, "gemini", "gemini-4-argon")
    assert default.target_model is None and argon.target_model == "gemini-4-argon"
    assert argon.digest != default.digest
    assert "gemini-4-argon" in argon.cost_line
    # Naming the default is the same preview as naming none.
    assert await service.preview(agent, "gemini", "gemini-3.8-flash") == default
    assert picked_model("gemini", "gemini-3.8-flash") is None
    first = await service.set_backend(
        agent,
        "gemini",
        0,
        actor,
        model="gemini-4-argon",
    )
    assert (first.backend, first.model) == ("gemini", "gemini-4-argon")
    assert resolve_agent_backend(None, first).model == "gemini-4-argon"
    channel = ChannelRef(tenant_id=str(agent.tenant_id), platform="discord", channel_id="any")
    async with sessions.begin() as session:
        resolved, _, source = await resolve_validated(session, channel, agent, enabled=True)
    assert resolved is not None and source == "agent"
    assert (resolved.backend, resolved.model) == ("gemini", "gemini-4-argon")
    assert resolved.content_digest() == agent_selection("gemini", "gemini-4-argon").content_digest()
    second = await service.set_backend(agent, "gemini", 1, actor, model="gemini-3.8-flash")
    assert second.model is None
    third = await service.revert(agent, actor, expected_revision=2)
    assert (third.backend, third.model) == ("gemini", "gemini-4-argon")
    cleared = await service.clear_backend(agent, 3, actor)
    assert (cleared.backend, cleared.model) == (None, None)


async def test_saving_the_current_provider_and_model_again_writes_nothing(owned) -> None:
    """A repeat pick adds no revision and no audit row; a different model still does."""
    service, agent, actor, sessions = owned
    await enable(service, agent, actor)
    first = await service.set_backend(agent, "gemini", 0, actor, model="gemini-4-argon")
    again = await service.set_backend(agent, "gemini", first.local, actor, model="gemini-4-argon")
    assert again == first, "the saved revision comes back unchanged"
    async with sessions() as session:
        rows = await security_audit.list_events(session, tenant_id=agent.tenant_id)
    assert [r.operation for r in rows if r.tool_name == "agent_backend"].count("set") == 1, (
        "a repeat pick adds no audit row"
    )
    other = await service.set_backend(agent, "gemini", first.local, actor, model="gemini-3.8-flash")
    assert other.local == first.local + 1 and other.model is None, "a new model is a new revision"


async def test_a_switch_without_an_origin_check_is_refused_as_source_unavailable(owned) -> None:
    """A turn runs a switch's target from the agent's source, so no validator means no run."""
    service, agent, actor, sessions = owned
    await enable(service, agent, actor)
    await service.set_backend(agent, "openai", 0, actor)
    channel = ChannelRef(tenant_id=str(agent.tenant_id), platform="discord", channel_id="any")
    async with sessions.begin() as session:
        with pytest.raises(AgentBackendRefused) as refused:
            await resolve_turn_backend(session, channel, agent, enabled=True)
        assert refused.value.reason == "source_unavailable", "fails closed, never unchecked"
        assert await mux_state.latest_config_revision(session, channel) is None, "nothing stored"
    async with sessions.begin() as session:
        resolved, _, source = await resolve_validated(session, channel, agent, enabled=True)
    assert resolved is not None and source == "agent", "the same turn resolves when checked"


@pytest.mark.parametrize(
    ("backend", "model"),
    [("gemini", "gemini-3.8-pro"), ("openai", "gemini-4-argon"), ("anthropic", "claude-opus-5-5")],
)
async def test_an_unselectable_model_is_refused_before_any_write(owned, backend, model) -> None:
    service, agent, actor, _ = owned
    await enable(service, agent, actor)
    with pytest.raises(AgentBackendRefused, match="model not selectable"):
        await service.preview(agent, backend, model)
    with pytest.raises(AgentBackendRefused, match="model not selectable"):
        await service.set_backend(agent, backend, 0, actor, model=model)
    assert await service.current(agent) is None


async def test_an_admin_allowlist_save_is_a_choice_the_keyed_default_never_overrides(
    owned, monkeypatch
) -> None:
    service, agent, actor, sessions = owned
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "set")
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "set")
    monkeypatch.delenv("DAIMON_CHANNEL_GEMINI_KEY", raising=False)
    default = await service.tenant_policy(agent.tenant_id)
    assert default.enabled_backends == ("anthropic", "openai"), "a key opts every tenant in"

    chosen_list = ("anthropic",)
    await service.set_tenant_allowlist(agent.tenant_id, chosen_list, default.revision, actor)

    async with sessions() as session:
        stored = await access_policy.load_access_policy(session, tenant_id=agent.tenant_id)
    assert stored.enabled_backends == chosen_list and stored.backends_explicit is True
    chosen = await service.tenant_policy(agent.tenant_id)
    assert chosen.enabled_backends == chosen_list

    await service.set_tenant_allowlist(agent.tenant_id, None, chosen.revision, actor)

    async with sessions() as session:
        followed = await access_policy.load_access_policy(session, tenant_id=agent.tenant_id)
    assert followed.backends_explicit is False, "None goes back to the deployment default"
    assert followed.enabled_backends == ("anthropic", "openai")


async def test_the_selfhosted_model_list_decides_the_offer_and_the_turn(owned):
    """An admin's list is checked, versioned and audited; a model off it is never offered,
    picked or admitted, and an empty list offers every model again."""
    from daimon.core.selfhosted_models import load_turn_setup
    from daimon.core.turn.errors import AdmissionDenied

    service, agent, actor, sessions = owned
    tenant = agent.tenant_id
    policy = await service.tenant_policy(tenant)
    await service.set_tenant_allowlist(tenant, ("anthropic", "selfhosted"), policy.revision, actor)
    await _selfhosted_offer(sessions, tenant, "gateway/a", "gateway/b", "other/c")
    assert [r.model_id for r in await service.selfhosted_catalog(tenant)] == [
        "gateway/a",
        "gateway/b",
        "other/c",
    ], "the checklist lists every model, whatever the list"

    revision = (await service.tenant_policy(tenant)).revision
    with pytest.raises(AgentBackendRefused) as refused:
        await service.set_selfhosted_models(tenant, ("Bad Id",), revision, actor)
    assert refused.value.reason == "model_list_invalid"
    for who, reason in (
        (replace(actor, subject=Subject(is_admin=False)), "admin_required"),
        (replace(actor, tenant_id=uuid.uuid4()), "tenant_mismatch"),
    ):
        with pytest.raises(AgentBackendRefused) as refused:
            await service.set_selfhosted_models(tenant, ("gateway/*",), revision, who)
        assert refused.value.reason == reason
    dry = await service.set_selfhosted_models(tenant, ("gateway/*",), revision, actor, dry_run=True)
    assert dry.selfhosted_models == ("gateway/*",)
    assert (await service.tenant_policy(tenant)).selfhosted_models is None, (
        "a dry run saves nothing"
    )

    saved = await service.set_selfhosted_models(
        tenant, (" gateway/* ", "gateway/*"), revision, actor
    )
    assert saved.selfhosted_models == ("gateway/*",) and saved.revision != revision
    with pytest.raises(AgentBackendRefused) as refused:
        await service.set_selfhosted_models(tenant, None, revision, actor)
    assert refused.value.reason == "stale_revision"
    events = await service.audit(tenant)
    assert [e.reason for e in events].count("selfhosted_models") == 1, "one audited write"

    offer = await service.model_offer(tenant)
    assert offer.selfhosted is not None
    assert [m.id for m in offer.selfhosted.models] == ["gateway/a", "gateway/b"]
    with pytest.raises(AgentBackendRefused) as refused:
        await service.preview(agent, "selfhosted", "other/c")
    assert refused.value.reason == "model_not_selectable"
    with pytest.raises(AgentBackendRefused):
        await service.selection_model(tenant, "selfhosted", "other/c")
    async with sessions() as session:
        with pytest.raises(AdmissionDenied) as denied:
            await load_turn_setup(
                session, tenant, "other/c", agent_id=None, settings=None, now=datetime.now(UTC)
            )
    assert denied.value.cause == "model_unavailable"

    async with sessions.begin() as session:
        other_tenant = (await make_tenant(session)).id
    await _selfhosted_offer(sessions, other_tenant, "other/c")
    assert (await service.tenant_policy(other_tenant)).selfhosted_models is None, "own tenant only"

    with pytest.raises(AgentBackendRefused) as refused:
        await service.set_selfhosted_models(tenant, (" ",), saved.revision, actor)
    assert refused.value.reason == "model_list_empty", "only None offers every model"
    with pytest.raises(AgentBackendRefused):
        await service.set_tenant_allowlist(
            tenant, ("anthropic",), saved.revision, actor, selfhosted_models=()
        )
    kept = await service.tenant_policy(tenant)
    assert (kept.enabled_backends, kept.revision) == (
        ("anthropic", "selfhosted"),
        saved.revision,
    ), "a refused model list keeps the provider list saved with it"
    both = await service.set_tenant_allowlist(
        tenant, ("anthropic", "selfhosted"), saved.revision, actor, selfhosted_models=("gateway/b",)
    )
    assert both.selfhosted_models == ("gateway/b",)
    cleared = await service.set_selfhosted_models(tenant, None, both.revision, actor)
    assert cleared.selfhosted_models is None
    assert (await service.preview(agent, "selfhosted", "other/c")).allowed


async def test_a_selfhosted_preview_says_the_catalogs_price_and_the_reply_limit(owned):
    service, agent, actor, sessions = owned
    tenant = agent.tenant_id
    policy = await service.tenant_policy(tenant)
    await service.set_tenant_allowlist(tenant, ("anthropic", "selfhosted"), policy.revision, actor)
    price = {
        "input": "0.25",
        "output": "1.5",
        "cache_read": "0.025",
        "request": "0.001",
        "long_context": {
            "above_input_tokens": 200_000,
            "input_multiplier": "2",
            "output_multiplier": "1.5",
        },
        "source": "table",
        "as_of": "2026-01-01T00:00:00Z",
    }
    await _selfhosted_offer(sessions, tenant, "gateway/a", price=price)
    for model in (None, "gateway/a"):
        preview = await service.preview(agent, "selfhosted", model)
        assert preview.cost_line == (
            "gateway/a: list price (USD/1M tokens; checked 2026-01-01): input $0.25, output $1.5, "
            "cache-read $0.025, cache-write $0.25; prompt > 200,000: input and cache x2, output "
            "x1.5. Each request adds $0.001. A reply stops once it has spent $0.50, the setup's "
            "reply limit. Excludes billing markup and external tools."
        ), model


async def test_a_selfhosted_pick_is_refused_where_the_feature_is_off(owned):
    from daimon.core.config import Settings

    service, agent, actor, sessions = owned
    tenant = agent.tenant_id
    policy = await service.tenant_policy(tenant)
    await service.set_tenant_allowlist(tenant, ("anthropic", "selfhosted"), policy.revision, actor)
    await _selfhosted_offer(sessions, tenant, "gateway/a")
    assert (await service.preview(agent, "selfhosted", "gateway/a")).allowed
    off = Settings(
        database={"url": "postgresql+asyncpg://localhost/unused"},
        features={"selfhosted_harness": "off"},
    )
    gated = AgentBackendService(sessions, enabled=True, deployment=off)
    with pytest.raises(AgentBackendRefused) as refused:
        await gated.preview(agent, "selfhosted", "gateway/a")
    assert refused.value.reason == "model_not_selectable"
    assert await gated.selfhosted_catalog(tenant) == ()


@pytest.mark.parametrize("patterns", [("all",), ("gateway/a", " all ")])
def test_a_model_list_naming_all_is_refused_as_plain_words(patterns: tuple[str, ...]) -> None:
    with pytest.raises(AgentBackendRefused) as refused:
        allowlist_patterns(patterns)
    assert refused.value.reason == "model_list_all", "only the choice of every model offers all"
    line, action = refusal_card(refused.value)
    assert "choose all models" in line and action is None
    assert "choose all models" in configuration_refusal("model_list_all")
    assert allowlist_patterns(("gateway/all", "all*")) == ("gateway/all", "all*"), (
        "a name may hold it"
    )


_CHEAP = {"slug": "cheap", "name": "Cheap"}
_PRIVATE = {
    "slug": "private",
    "name": "Private",
    "no_retention": True,
    "input_multiplier": "2",
    "output_multiplier": "4",
    "context_window": 1000,
}
_PRICED = {
    "input": "1",
    "output": "1",
    "cache_read": "0.5",
    "source": "reported",
    "as_of": "2026-01-01T00:00:00Z",
}


async def _held(owned) -> tuple[BackendAgent, HostRule]:
    """`owned`'s agent on gateway/a, held to hosts that keep no data."""
    service, agent, actor, sessions = owned
    policy = await service.tenant_policy(agent.tenant_id)
    await service.set_tenant_allowlist(
        agent.tenant_id, ("anthropic", "openai", "selfhosted"), policy.revision, actor
    )
    await _selfhosted_offer(
        sessions,
        agent.tenant_id,
        *("gateway/a", "gateway/b", "gateway/c", "gateway/old"),
        effort=("gateway/a", "gateway/b"),
        price=_PRICED,
        hosts={
            "gateway/a": [_CHEAP, _PRIVATE],
            "gateway/b": [_PRIVATE],
            "gateway/c": [_CHEAP],
        },
    )
    rule = HostRule(no_retention=True)
    # Its id is the one its record derives, as a turn names it.
    agent_id = derive_agent_uuid(tenant_id=agent.tenant_id, ma_agent_id="sh_agent_a")
    agent = agent.model_copy(update={"agent_id": agent_id})
    saved = await service.set_backend(
        agent, "selfhosted", 0, actor, model="gateway/a", settings=AgentSettings(hosts=rule)
    )
    assert saved.hosts == rule
    return agent, rule


async def test_an_agents_host_rule_outlives_every_change_but_its_own(owned):
    """A switch, an effort and cleared settings keep it; only a rule for any host lifts it."""
    service, _, actor, _ = owned
    agent, rule = await _held(owned)

    switched = await service.set_backend(agent, "selfhosted", 1, actor, model="gateway/b")
    assert (switched.model, switched.hosts) == ("gateway/b", rule), "a switch keeps the rule"
    high = AgentSettings(effort="high")
    effort = await service.set_settings(agent, high, switched.local, actor)
    assert (effort.effort, effort.hosts) == ("high", rule), "other settings keep the rule"
    cleared = await service.set_settings(agent, AgentSettings(), effort.local, actor)
    assert (cleared.effort, cleared.hosts) == (None, rule), "cleared settings keep the rule"

    lifted = await service.set_settings(
        agent, AgentSettings(hosts=HostRule()), cleared.local, actor
    )
    assert lifted.hosts is None, "any host is stored as no rule"
    assert (await service.set_backend(agent, "openai", lifted.local, actor)).backend == "openai"


async def test_an_agent_held_to_hosts_refuses_what_they_cannot_run(owned):
    """Another provider, a model none of them runs, and one whose hosts nobody can name
    (a gateway or a harness without the ability) are refused, and nothing changes."""
    service, _, actor, _ = owned
    agent, rule = await _held(owned)
    for backend, model, reason in (
        ("anthropic", None, "hosts_other_provider"),
        ("openai", None, "hosts_other_provider"),
        ("selfhosted", "gateway/c", "hosts_not_offered"),
        ("selfhosted", "gateway/old", "hosts_unknown"),
    ):
        for refused_by in (
            service.preview(agent, backend, model),
            service.set_backend(agent, backend, 1, actor, model=model),
        ):
            with pytest.raises(AgentBackendRefused) as refused:
                await refused_by
            assert refused.value.reason == reason, f"{backend} {model}"
        assert "host" in refusal_card(refused.value)[0], "the refusal says why"
    with pytest.raises(AgentBackendRefused) as refused:
        await service.clear_backend(agent, 1, actor)
    assert refused.value.reason == "hosts_other_provider", "clearing goes back to Claude"
    current = await service.current(agent)
    assert current is not None and (current.local, current.hosts) == (1, rule)


async def test_a_held_agents_turns_go_out_held(owned):
    """Whatever model a turn runs, it is held to the allowed hosts at their dearest price
    and limits, or refused."""
    from daimon.core.selfhosted_models import load_turn_setup
    from daimon.core.turn.errors import AdmissionDenied

    _, _, _, sessions = owned
    agent, _ = await _held(owned)
    tenant, now = agent.tenant_id, datetime.now(UTC)

    async def turn(model: str, agent_id: str | None):
        async with sessions() as session:
            return await load_turn_setup(
                session, tenant, model, agent_id=agent_id, settings=None, now=now
            )

    held = await turn("gateway/a", "sh_agent_a")
    assert held.hosts is not None
    assert (held.hosts.only, held.hosts.no_retention) == (["private"], True)
    assert (held.model.price.input, held.model.price.output) == (2, 4), "the host's own price"
    assert held.model.context_window == held.hosts.context_window == 1000
    assert (await turn("gateway/a", None)).hosts is None, "no agent, no rule"
    for model in ("gateway/c", "gateway/old"):
        with pytest.raises(AdmissionDenied) as denied:
            await turn(model, "sh_agent_a")
        assert denied.value.cause == "host_rule", model


async def test_a_copy_of_a_held_agent_is_held_too(owned):
    """The copy starts on its source's model and rule, whatever it was born on."""
    service, _, actor, sessions = owned
    agent, rule = await _held(owned)
    async with sessions.begin() as session:
        await copy_host_rule(
            session,
            tenant_id=agent.tenant_id,
            source_id="sh_agent_a",
            copy_id="sh_agent_copy",
            copy_name="copy",
        )
    copy_id = derive_agent_uuid(tenant_id=agent.tenant_id, ma_agent_id="sh_agent_copy")
    copied = agent.model_copy(update={"name": "copy", "agent_id": copy_id})
    current = await service.current(copied)
    assert current is not None
    assert (current.backend, current.model, current.hosts) == ("selfhosted", "gateway/a", rule)
    same = await service.set_backend(copied, "selfhosted", current.local, actor, model="gateway/a")
    assert same.hosts == rule, "starting it on the source's model keeps the rule"
