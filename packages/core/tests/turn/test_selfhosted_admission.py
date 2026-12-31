"""Self-hosted admission must never touch an Anthropic client."""

from dataclasses import replace
from datetime import UTC, datetime

import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaLimitedNetwork
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.channel_backend import channel_ref
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.selfhosted_setup import DEPLOYMENT_TOKEN, HARNESS_URL, deployment_setup
from daimon.core.stores import mux_state
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.selfhosted_resources import (
    SelfHostedAgents,
    SelfHostedEnvironments,
)
from daimon.core.stores.tenants import set_funding_mode
from daimon.core.turn.admission import AdmissionDenied, admit
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn_hold import RequesterOrg
from daimon.testing.factories import make_account, make_tenant, make_tenant_config
from daimon.testing.ma_models import ma_environment
from daimon.testing.turn_fakes import deps_for_pinned_mux
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.profiles.selfhosted import LOOP
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic

from ..stores.test_selfhosted_resources import agent_spec, environment_spec, scope


class ForbiddenAnthropic:
    def __getattr__(self, name: str) -> object:
        raise AssertionError(f"Anthropic access during selfhosted admission: {name}")


@pytest.mark.parametrize("agent_backends", [False, True])
@pytest.mark.parametrize("sealed", [False, True])
async def test_admits_without_anthropic_key_or_calls(
    db_session,
    db_session_factory,
    monkeypatch,
    tmp_path,
    agent_backends,
    sealed,
):
    def forbidden(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"Anthropic access during selfhosted admission: {request.url}")

    # A keyed install looks a name no record holds up at Anthropic; this one has no key.
    keyless = AsyncAnthropic(
        api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(forbidden)),
    )
    monkeypatch.delenv("DAIMON_ANTHROPIC__API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    # Nobody set this team up: the deployment's settings alone serve it.
    monkeypatch.setenv(HARNESS_URL, "https://harness.example")
    monkeypatch.setenv(DEPLOYMENT_TOKEN, "deployment-token")
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_tenant_config(
        db_session, tenant=tenant, agent_name="daimon", environment_name="default"
    )
    await set_funding_mode(db_session, tenant_id=tenant.id, funding_mode="operator_funded")
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            channel_rules={"channel": ChannelRule(readers="inside")} if sealed else {},
        ),
    )
    revision = ConfigRevision.create(
        channel_ref(tenant.id, "discord", "channel"),
        1,
        resolve_default(
            BackendConfig(backend=LOOP.provider, profile="selfhosted.loop", model="gpt-6-luna")
        ),
    )
    await mux_state.put_config_revision(db_session, revision)
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    agent = await SelfHostedAgents(db_session_factory).create(authorized, agent_spec(), key="agent")
    env = await SelfHostedEnvironments(db_session_factory).create(
        authorized, environment_spec(), key="env"
    )

    deps = replace(
        deps_for_pinned_mux(keyless, db_session_factory),
        defaults_root=tmp_path,
        channel_backends=True,
        agent_backends=agent_backends,
    )
    result = await admit(
        deps,
        event_role_ids=None,
        origin="chat",
        tenant_id=tenant.id,
        requester_org=RequesterOrg.HOST,
        platform="discord",
        external_user_id="caller",
        channel_id="channel",
        now=datetime.now(UTC),
    )
    assert result.agent.id == agent.ref.id and result.environment.id == env.ref.id
    assert result.agent.model.id == "gpt-6-luna"
    setup = deployment_setup(tenant.id)
    assert setup is not None and result.selfhosted_harness_id == setup.agent_id
    assert result.backend_revision == revision
    assert result.source_sealed == sealed
    assert result.memory_read_only == sealed
    assert result.grant is not None and "daimon" in result.grant.agent.names
    assert result.channel_skills == ()
    await drain_outcomes()

    # The same local projection still passes through policy and archive gates.
    async with db_session_factory.begin() as db:
        await set_access_policy(
            db,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(
                agent_rules={"daimon": AgentRule(runs_in=("other",))},
            ),
        )
    with pytest.raises(AdmissionDenied, match="runs_elsewhere"):
        await admit(
            deps,
            event_role_ids=None,
            origin="chat",
            tenant_id=tenant.id,
            requester_org=RequesterOrg.HOST,
            platform="discord",
            external_user_id="caller",
            channel_id="channel",
            now=datetime.now(UTC),
        )
    await SelfHostedAgents(db_session_factory).archive(authorized, agent.ref, key="archive")
    with pytest.raises(MAResolverMissError):
        await admit(
            deps,
            event_role_ids=None,
            origin="chat",
            tenant_id=tenant.id,
            requester_org=RequesterOrg.HOST,
            platform="discord",
            external_user_id="caller",
            channel_id="channel",
            now=datetime.now(UTC),
        )
    # An archived concrete responder must not erase the tenant's live
    # replacement merely because both records have the same friendly name.
    from daimon.core.scope import TenantScopeRef
    from daimon.core.stores.scoped_config_read import get_scope
    from daimon.core.stores.thread_agent_bindings import create_binding

    replacement = await SelfHostedAgents(db_session_factory).create(
        authorized, agent_spec(), key="replacement"
    )
    assert replacement.ref != agent.ref
    async with db_session_factory.begin() as db:
        await create_binding(
            db,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="channel",
            thread_id="bound",
            responder_ma_agent_id=agent.ref.id,
            responder_name="daimon",
        )
    with pytest.raises(MAResolverMissError):
        await admit(
            deps,
            event_role_ids=None,
            origin="chat",
            tenant_id=tenant.id,
            requester_org=RequesterOrg.HOST,
            platform="discord",
            external_user_id="caller",
            channel_id="channel",
            thread_id="bound",
            now=datetime.now(UTC),
        )
    async with db_session_factory() as db:
        retained = await get_scope(db, scope=TenantScopeRef(tenant_id=tenant.id))
        assert retained is not None and retained.agent_name == "daimon"
    await drain_outcomes()


async def test_bound_responder_is_an_exact_id_never_a_name(db_session, db_session_factory):
    from daimon.core.turn.selfhosted_records import resolve_records

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    await SelfHostedAgents(db_session_factory).create(
        authorized, agent_spec("ag_foreign"), key="namesake"
    )
    await SelfHostedEnvironments(db_session_factory).create(
        authorized, environment_spec(), key="env"
    )
    with pytest.raises(MAResolverMissError):
        await resolve_records(
            db_session_factory,
            authorized,
            agent_name="ag_foreign",
            environment_name="default",
            responder_id="ag_foreign",
        )


@pytest.mark.fresh_schema
@pytest.mark.parametrize("agent_backends", [False, True])
async def test_agent_selected_selfhosted_is_refused_before_anthropic(
    db_session, db_session_factory, monkeypatch, agent_backends
):
    """A record agent's stored self-hosted choice the tenant's offer cannot run (here a
    legacy one with no model) is refused at its preference, never reaching Anthropic."""
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores import agent_backends as preferences

    monkeypatch.delenv("DAIMON_ANTHROPIC__API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_tenant_config(
        db_session, tenant=tenant, agent_name="daimon", environment_name="default"
    )
    await set_funding_mode(db_session, tenant_id=tenant.id, funding_mode="operator_funded")
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    agent = await SelfHostedAgents(db_session_factory).create(authorized, agent_spec(), key="agent")
    await SelfHostedEnvironments(db_session_factory).create(
        authorized, environment_spec(), key="env"
    )
    await preferences.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.ref.id),
        local=1,
        backend=LOOP.provider,
        digest="legacy",
        previous_local=None,
        agent_name="daimon",
        preview_digest="legacy",
    )
    await db_session.commit()
    deps = replace(
        deps_for_pinned_mux(ForbiddenAnthropic(), db_session_factory),
        channel_backends=True,
        agent_backends=agent_backends,
    )
    with pytest.raises(AdmissionDenied, match="backend_unsupported") as refused:
        await admit(
            deps,
            event_role_ids=None,
            origin="chat",
            tenant_id=tenant.id,
            requester_org=RequesterOrg.HOST,
            platform="discord",
            external_user_id="caller",
            channel_id="channel",
            now=datetime.now(UTC),
        )
    assert refused.value.cause == "agent_backend"
    await drain_outcomes()


@pytest.mark.parametrize("kind", ["agent", "environment"])
async def test_invalid_local_records_become_admission_denials(db_session, db_session_factory, kind):
    from daimon.core.turn.selfhosted_records import resolve_records
    from sqlalchemy import text

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    await SelfHostedAgents(db_session_factory).create(authorized, agent_spec(), key="agent")
    await SelfHostedEnvironments(db_session_factory).create(
        authorized, environment_spec(), key="env"
    )
    table = "selfhosted_agents" if kind == "agent" else "selfhosted_environments"
    async with db_session_factory.begin() as db:
        await db.execute(text(f"UPDATE {table} SET spec = spec - 'name'"))
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await resolve_records(
            db_session_factory,
            authorized,
            agent_name="daimon",
            environment_name="default",
            responder_id=None,
        )


async def test_keyed_name_only_config_resolves_the_record_holding_the_name(
    db_session, db_session_factory, monkeypatch
):
    """A keyed install whose channel names a converted agent takes the record path.

    The record has no backend of its own here, so admission ends at the refusal that
    a record never runs on Managed Agents: reached only once the name meant the record.
    """
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_tenant_config(
        db_session, tenant=tenant, agent_name="daimon", environment_name="default"
    )
    await set_funding_mode(db_session, tenant_id=tenant.id, funding_mode="operator_funded")
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    await SelfHostedAgents(db_session_factory).create(authorized, agent_spec(), key="agent")
    await SelfHostedEnvironments(db_session_factory).create(
        authorized, environment_spec(), key="env"
    )
    deps = replace(
        deps_for_pinned_mux(ForbiddenAnthropic(), db_session_factory),
        channel_backends=True,
        agent_backends=True,
    )

    with pytest.raises(AdmissionDenied) as denied:
        await admit(
            deps,
            event_role_ids=None,
            origin="chat",
            tenant_id=tenant.id,
            requester_org=RequesterOrg.HOST,
            platform="discord",
            external_user_id="caller",
            channel_id="channel",
            now=datetime.now(UTC),
        )

    assert denied.value.cause == "record_on_claude", f"the record path refuses: {denied.value!r}"
    await drain_outcomes()


async def test_a_step_runs_its_own_model_on_a_selfhosted_channel_pin(
    db_session, db_session_factory, monkeypatch
):
    """The harness record a self-hosted pin runs takes a workflow step's offered model."""
    from daimon.core._models import Tenant
    from daimon.core.selfhosted_models import refresh_catalog

    from ..test_selfhosted_models import ASTRA, ENVIRON, FLASH, FakeHarness, selfhosted_setup

    monkeypatch.delenv("DAIMON_ANTHROPIC__API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    setup = await selfhosted_setup(db_session)
    async with FakeHarness([ASTRA, FLASH]).client() as http:
        await refresh_catalog(
            db_session_factory, setup, http=http, environ=ENVIRON, now=datetime.now(UTC)
        )
    tenant = await db_session.get(Tenant, setup.tenant_id)
    account = await make_account(db_session, tenant=tenant)
    await make_tenant_config(
        db_session, tenant=tenant, agent_name="daimon", environment_name="default"
    )
    await set_funding_mode(db_session, tenant_id=setup.tenant_id, funding_mode="operator_funded")
    authorized = scope(str(setup.tenant_id), str(account.id))
    await SelfHostedAgents(db_session_factory).create(authorized, agent_spec(), key="agent")
    lane = ConfigRevision.create(
        channel_ref(setup.tenant_id, "discord", "channel"),
        1,
        resolve_default(
            BackendConfig(backend=LOOP.provider, profile=LOOP.profile_id, model=FLASH["id"])
        ),
    )
    await mux_state.put_config_revision(db_session, lane)
    await db_session.commit()
    deps = replace(
        deps_for_pinned_mux(ForbiddenAnthropic(), db_session_factory), channel_backends=True
    )
    result = await admit(
        deps,
        event_role_ids=None,
        origin="routine",
        tenant_id=setup.tenant_id,
        requester_org=RequesterOrg.HOST,
        platform="discord",
        external_user_id="caller",
        channel_id="channel",
        now=datetime.now(UTC),
        step_model=ASTRA["id"],
    )
    assert result.backend_revision is not None and result.backend_revision_origin == "channel"
    assert result.backend_revision.model == ASTRA["id"], "the step's model, not the pin's"
    assert result.backend_revision.local != lane.local, "a revision of its own"
    await drain_outcomes()


@pytest.mark.parametrize("network", ["unrestricted", "limited"])
async def test_a_converted_agents_first_turn_makes_its_environment_record(
    db_session, db_session_factory, monkeypatch, network
):
    """On a keyed install the workspace's environment is at Anthropic, and nobody ran a setup.
    A network limit has no place on a record, so that environment is never opened up."""
    monkeypatch.setenv(HARNESS_URL, "https://harness.example")
    monkeypatch.setenv(DEPLOYMENT_TOKEN, "deployment-token")
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_tenant_config(
        db_session, tenant=tenant, agent_name="daimon", environment_name="default"
    )
    await set_funding_mode(db_session, tenant_id=tenant.id, funding_mode="operator_funded")
    revision = ConfigRevision.create(
        channel_ref(tenant.id, "discord", "channel"),
        1,
        resolve_default(
            BackendConfig(backend=LOOP.provider, profile="selfhosted.loop", model="gpt-6-luna")
        ),
    )
    await mux_state.put_config_revision(db_session, revision)
    await db_session.commit()
    authorized = scope(str(tenant.id), str(account.id))
    await SelfHostedAgents(db_session_factory).create(authorized, agent_spec(), key="agent")
    # ma_environment shares its default cloud config; this test changes its network.
    at_anthropic = ma_environment(id="env_ws", name="default", tenant_id=tenant.id).model_copy(
        deep=True
    )
    assert at_anthropic.config.type == "cloud"
    if network == "limited":
        at_anthropic.config.networking = BetaLimitedNetwork(
            type="limited",
            allowed_hosts=["example.com"],
            allow_mcp_servers=False,
            allow_package_managers=False,
        )
    router = MARouter()
    router.add_environment_list(at_anthropic)
    router.add_environment(at_anthropic)
    deps = replace(
        deps_for_pinned_mux(build_fake_anthropic(router.dispatch), db_session_factory),
        channel_backends=True,
        agent_backends=True,
    )

    async def ask():
        return await admit(
            deps,
            event_role_ids=None,
            origin="chat",
            tenant_id=tenant.id,
            requester_org=RequesterOrg.HOST,
            platform="discord",
            external_user_id="caller",
            channel_id="channel",
            now=datetime.now(UTC),
        )

    if network == "limited":
        with pytest.raises(MAResolverMissError):
            await ask()
        return
    first, second = await ask(), await ask()
    assert first.environment.id == second.environment.id, "one record, made once"
    assert first.environment.name == "default"
    await drain_outcomes()
