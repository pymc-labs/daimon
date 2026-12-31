"""Actual normal admission keeps authorized native bindings after channel edits."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import httpx
import pytest
from daimon.core import channel_backend
from daimon.core.authz import Subject
from daimon.core.channel_backend import AgentSettings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.session_compat import DEFAULT_MA_CAPABILITIES
from daimon.core.stores import mux_state
from daimon.core.stores.domain import AgentBackendRevision
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.stores.thread_models import put_thread_consent, set_thread_model
from daimon.core.turn.admission import admit_impl
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.openai_host import OpenAIHostRuntime, prepare_openai
from daimon.core.turn.openai_state import OpenAIRecoveryJournal, OpenAIUsageRevisions
from daimon.core.turn.prepare import (
    ProviderPreparationRequest,
    _shared_thread,  # pyright: ignore[reportPrivateUsage]
    bind_session,
)
from daimon.core.turn_hold import RequesterOrg
from daimon.testing.db import require_owned_sessionmaker
from daimon.testing.factories import (
    make_account,
    make_ledger_entry,
    make_platform_principal,
    make_tenant,
    make_tenant_config,
)
from daimon.testing.ma_models import ma_agent
from daimon.testing.turn_router import build_turn_router
from mux.contracts.config import BackendConfig
from mux.contracts.ids import ResourceRef, Revision, ThreadRef
from mux.contracts.resources import SessionSpec
from mux.drivers.openai.session_controls import SessionControls
from mux.drivers.openai.transport import SDKTransport
from mux.errors import ScopeViolation
from mux.state.lease import Slot
from mux.state.memory import MemoryStateStore
from mux.testing.drivers.anthropic.ma import json_body, make_fake_memory_store_handler
from mux.testing.drivers.anthropic.ma_models import ma_session
from mux.testing.isolated_sdk import build_async_anthropic, build_async_openai
from structlog.testing import capture_logs

from .test_openai_host import SESSION_ID, Wire
from .test_provider_dispatch import (
    ACCOUNT,
    PROFILE,
    REVISION,
    SCOPE,
    TENANT,
    admission,
    deps_for_pinned_mux,
)


@pytest.fixture
def initial_backend(request):
    return getattr(request, "param", "openai")


def preference_for(host):
    service = channel_backend.AgentBackendService(host.sessions, enabled=True)
    agent = channel_backend.BackendAgent(
        tenant_id=TENANT,
        agent_id=derive_agent_uuid(tenant_id=TENANT, ma_agent_id="ag_parity_test"),
        name="test-agent",
        configuration_digest="actual-offline-agent",
        model="claude-sonnet-4-6",
    )
    actor = channel_backend.BackendActor(TENANT, ACCOUNT, Subject(is_admin=True))
    return service, agent, actor


def unrunnable(monkeypatch, provider):
    """`provider` can't run here, so a switch to it is refused rather than applied."""
    runnable = channel_backend.RUNNABLE_PROFILES
    left = frozenset(p for p in runnable if not p.startswith(f"{provider}."))
    monkeypatch.setattr(channel_backend, "RUNNABLE_PROFILES", left)


@pytest.fixture(params=["memory", "postgres"])
async def selector_host(
    db_preflight, db_session_factory, db_clean, request, initial_backend, provider_keys
):
    try:
        require_owned_sessionmaker(db_session_factory)
    except ValueError:
        pytest.skip("native selector proofs require an owned lane DB or isolated CI")
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db, id=TENANT, platform="slack")
        account = await make_account(db, tenant=tenant, id=ACCOUNT)
        await make_platform_principal(
            db, platform="slack", external_id="caller", tenant=tenant, account=account
        )
        await make_tenant_config(
            db, tenant=tenant, agent_name="test-agent", environment_name="test-env"
        )
        await make_ledger_entry(db, tenant=tenant, delta_usd=Decimal(100))
        if initial_backend is not None:
            await channel_backend.set_channel_backend(
                db,
                REVISION.channel,
                BackendConfig(backend="openai", profile=PROFILE, model="gpt-6-luna"),
            )
    store = (
        MemoryStateStore() if request.param == "memory" else PostgresStateStore(db_session_factory)
    )
    if initial_backend is not None:
        await store.put_config_revision(REVISION)
    wire = Wire()
    wire.expected_spend_limit = None
    ancillary = build_turn_router(str(TENANT))
    memory = make_fake_memory_store_handler()
    calls, created = [], []
    handover_agents = {}

    def create(req, match):
        body = json_body(req)
        id_ = f"ancillary-session-{len(created) + 1}"
        created.append(id_)
        result = ma_session(
            id=id_,
            agent_id=body["agent"] if isinstance(body["agent"], str) else body["agent"]["id"],
            environment_id="env_parity_test",
            metadata=body.get("metadata"),
            resources=body.get("resources", ()),
        )
        ancillary.add_session(result, with_archive=True)
        return httpx.Response(200, json=result.model_dump(mode="json"))

    ancillary.add("POST", r"/v1/sessions", create)

    def handle(req):
        calls.append(req)
        target = handover_agents.get(req.url.path.rsplit("/", 1)[-1])
        if req.method == "GET" and req.url.path.startswith("/v1/agents/") and target is not None:
            return httpx.Response(200, json=target.model_dump(mode="json"))
        if req.method == "GET" and req.url.path == "/v1/agents" and handover_agents:
            listed = ancillary.dispatch(req).json()
            listed["data"].extend(
                agent.model_dump(mode="json") for agent in handover_agents.values()
            )
            return httpx.Response(200, json=listed)
        return (
            memory(req) if req.url.path.startswith("/v1/memory_stores") else ancillary.dispatch(req)
        )

    async def plan(request):
        return SessionSpec(
            agent=ResourceRef(
                id="native-agent",
                kind="agent",
                provider="openai",
                account_scope_id="project",
                tenant_id=SCOPE.tenant_id,
                account_id=SCOPE.account_id,
            ),
            agent_revision=Revision(local=0),
            config_revision=request.admission.backend_revision.local,
        )

    async with (
        build_async_openai(
            transport=httpx.MockTransport(wire.handle),
            api_key="offline",
            base_url="https://openai.invalid/v1",
        ) as sdk,
        build_async_anthropic(
            transport=httpx.MockTransport(handle),
            api_key="offline",
            base_url="https://anthropic.invalid",
        ) as client,
    ):

        async def read_counterpart(selected):
            from daimon.core.stores.neutral_catalog import AgentRevision
            from mux.contracts.resources import Agent

            return AgentRevision(
                catalog_id="handover-counterpart",
                local_revision=1,
                principal_id="host",
                agent=Agent(
                    ref=ResourceRef(
                        id="native-agent",
                        kind="agent",
                        provider="openai",
                        account_scope_id="project",
                        tenant_id=selected.scope.tenant_id,
                        account_id=selected.scope.account_id,
                    ),
                    revision=Revision(local=1),
                    created_at=datetime.now(UTC),
                    spec=selected.target_spec,
                ),
            )

        runtime = OpenAIHostRuntime(
            lambda revision, scope: SDKTransport(sdk),
            OpenAIRecoveryJournal(),
            OpenAIUsageRevisions(),
            read_agent_counterpart=read_counterpart,
            account_scope_id="project",
            session_plan=plan,
            authorization=lambda scope, kind, id_: scope == SCOPE,
            controls=SessionControls(
                model="gpt-6-luna", multi_agent_enabled=False, container_size="small"
            ),
        )
        deps = replace(
            deps_for_pinned_mux(client, db_session_factory),
            channel_backends=True,
            state_store=store,
            turn_runtimes={PROFILE: runtime},
        )
        native = (
            await prepare_openai(
                ProviderPreparationRequest(
                    deps,
                    replace(admission(), agent=ma_agent(id="ag_parity_test", name="test-agent")),
                    SCOPE,
                    TENANT,
                    "slack",
                    "caller",
                    "thread",
                    ACCOUNT,
                    True,
                    DEFAULT_MA_CAPABILITIES,
                    None,
                    datetime.now(UTC) + timedelta(seconds=30),
                    lambda: datetime.now(UTC),
                )
            )
            if initial_backend is not None
            else None
        )
        admitted = []

        async def admit_thread(thread, origin="chat", **options):
            current = await admit_impl(
                deps,
                origin=origin,
                tenant_id=TENANT,
                requester_org=RequesterOrg.HOST,
                platform="slack",
                external_user_id="caller",
                event_role_ids=None,
                channel_id="channel",
                thread_id=thread,
                now=datetime.now(UTC),
                **options,
            )
            admitted.append(current)
            return current

        async def prepare(thread, **options):
            current = await admit_thread(thread)
            return await bind_session(
                deps,
                current,
                tenant_id=TENANT,
                platform="slack",
                external_user_id="caller",
                thread_id=thread,
                session_account_id=ACCOUNT,
                reuse_existing=True,
                **options,
            )

        async def change(config=None):
            async with db_session_factory.begin() as db:
                return await channel_backend.set_channel_backend(
                    db, REVISION.channel, config or BackendConfig()
                )

        slot = Slot(
            thread=ThreadRef(channel=REVISION.channel, thread_id="thread"), account_id=str(ACCOUNT)
        )
        yield SimpleNamespace(
            deps=deps,
            store=store,
            wire=wire,
            calls=calls,
            created=created,
            native=native,
            admitted=admitted,
            handover_agents=handover_agents,
            prepare=prepare,
            admit=admit_thread,
            change=change,
            sessions=db_session_factory,
            slot=slot,
        )


async def test_authorized_existing_binding_retains_revision_and_new_thread_uses_current(
    selector_host,
):
    host = selector_host
    first = await host.prepare("thread")
    binding = await host.store.get_binding(host.slot)
    assert binding is not None
    current = await host.change()
    existing = await host.prepare("thread")
    new = await host.prepare("new-thread")
    assert first.session_ref == existing.session_ref == host.native.session_ref
    assert existing.ma_session_id == SESSION_ID and existing.reused
    assert existing.admission.backend_revision == REVISION
    assert await host.store.get_binding(host.slot) == binding
    assert new.admission.backend_revision == current and current.local == 2
    assert new.admission.backend_revision.backend == "anthropic"
    assert new.session_ref is None  # Preserve the existing Anthropic prepared shape.
    assert new.ma_session_id != existing.ma_session_id
    assert [item.backend_revision for item in host.admitted] == [REVISION, REVISION, current]
    assert len([req for req in host.wire.requests if req.method == "POST"]) == 1
    assert host.created == [new.ma_session_id]
    assert all(req.url.host == "openai.invalid" for req in host.wire.requests)
    assert all(req.url.host == "anthropic.invalid" for req in host.calls)


async def test_a_conversation_that_recorded_no_values_is_admitted_as_started_all_on(
    selector_host,
):
    """A provider conversation that recorded no identity values (each made before them, or
    with each at its default) is prepared as started with every value On, so switching its
    channel to Dynamic or Off keeps it until /new."""
    host = selector_host
    await host.prepare("thread")
    binding = await host.store.get_binding(host.slot)
    assert binding is not None and "identity_features" not in binding.native_refs
    recorded = (await host.prepare("thread")).admission.recorded_identity
    assert recorded is not None and not recorded.values, "read as every value On"


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_preparation_pins_the_default_before_any_turn_or_backend_change(selector_host):
    host = selector_host
    first = await host.prepare("thread")
    binding = await host.store.get_binding(host.slot)
    assert binding is not None
    assert binding.config_revision == 0
    assert binding.profile == "anthropic.managed_agents"
    assert binding.native_refs["session"] == first.ma_session_id
    assert first.admission.backend_revision is None
    assert first.admission.backend_footer_profile is None
    assert host.wire.requests == []
    assert not any(req.url.path.endswith("/events") for req in host.calls)

    latest = await host.change(BackendConfig(backend="openai", profile=PROFILE, model="gpt-6-luna"))
    again = await host.prepare("thread")
    fresh = await host.prepare("new-thread")
    assert again.ma_session_id == first.ma_session_id and again.reused
    assert again.session_ref is None and again.admission.backend_revision is None
    assert again.admission.backend_footer_profile == "anthropic.managed_agents"
    assert await host.store.get_binding(host.slot) == binding
    assert fresh.admission.backend_revision == latest
    assert fresh.session_ref is not None and fresh.session_ref.provider == "openai"
    assert fresh.admission.backend_footer_profile == PROFILE
    assert len([req for req in host.wire.requests if req.method == "POST"]) == 1
    assert host.created == [first.ma_session_id]


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_default_binding_ignores_an_ineligible_new_setting_but_new_thread_refuses(
    selector_host, monkeypatch
):
    host = selector_host
    first = await host.prepare("thread")
    await host.change(BackendConfig(backend="openai", profile=PROFILE, model="gpt-6-luna"))
    monkeypatch.setattr(
        channel_backend, "RUNNABLE_PROFILES", channel_backend.RUNNABLE_PROFILES - {PROFILE}
    )
    before = (len(host.wire.requests), len(host.calls))
    retained = await host.admit("thread")
    assert retained.backend_revision is None
    assert retained.backend_footer_profile == "anthropic.managed_agents"
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await host.admit("new-thread")
    assert (len(host.wire.requests), len(host.calls)) == before
    binding = await host.store.get_binding(host.slot)
    assert binding is not None and binding.native_refs["session"] == first.ma_session_id


async def test_a_provider_no_longer_configured_refuses_its_native_binding(
    selector_host, monkeypatch
):
    host = selector_host
    binding = await host.store.get_binding(host.slot)
    monkeypatch.delenv(DEFAULT_KEY_ENV[REVISION.backend])
    before = (len(host.wire.requests), len(host.calls))
    with capture_logs() as logs, pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await host.prepare("thread")
    assert any(row.get("stage") == "workspace_policy" for row in logs)
    assert any(row.get("stage") == "channel_policy" for row in logs)
    assert (len(host.wire.requests), len(host.calls)) == before
    assert await host.store.get_binding(host.slot) == binding


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_agent_preference_and_revert_select_new_threads_without_channel_override(
    selector_host, monkeypatch
):
    host = selector_host
    original = await host.prepare("thread")
    original_binding = await host.store.get_binding(host.slot)
    async with host.sessions() as db:
        previous_revision, _ = await mux_state.latest_config_revision_and_sharing(
            db, REVISION.channel
        )
    service, agent, actor = preference_for(host)
    changed = await service.set_backend(agent, "openai", 0, actor)
    unrunnable(monkeypatch, "openai")
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await host.admit("new-thread")
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await host.prepare("new-thread")
    async with host.sessions() as db:
        # The pre-origin image's reader has no origin filter. A refused turn
        # must leave no row that it could interpret as a channel override.
        legacy_revision, _ = await mux_state.latest_config_revision_and_sharing(
            db, REVISION.channel
        )
        assert legacy_revision == previous_revision
    old = await host.prepare("thread")
    assert old.ma_session_id == original.ma_session_id and old.admission.backend_revision is None
    assert old.admission.backend_footer_profile == "anthropic.managed_agents"
    assert await host.store.get_binding(host.slot) == original_binding
    # M03: the thread tried to follow its agent to OpenAI, which can't serve it here;
    # that move was withdrawn, so nothing is left to move it on a later message.
    from daimon.core.stores import thread_provider_releases

    async with host.sessions() as db:
        assert await thread_provider_releases.requested_generation(db, host.slot) is None
    restored = await service.revert(agent, actor, expected_revision=changed.local)
    assert restored.backend is None and restored.previous_local == changed.local
    new_default = await host.prepare("after-revert")
    assert new_default.admission.backend_revision is None and new_default.session_ref is None
    assert host.wire.requests == []


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_preexisting_legacy_mapping_retains_default_when_the_feature_is_enabled(
    selector_host,
):
    host = selector_host
    admitted = await host.admit("thread")
    old = await bind_session(
        replace(host.deps, channel_backends=False),
        admitted,
        tenant_id=TENANT,
        platform="slack",
        external_user_id="caller",
        thread_id="thread",
        session_account_id=ACCOUNT,
        reuse_existing=True,
    )
    assert await host.store.get_binding(host.slot) is None
    await host.change(BackendConfig(backend="openai", profile=PROFILE, model="gpt-6-luna"))
    retained = await host.prepare("thread")
    assert retained.admission.backend_revision is None
    assert retained.ma_session_id == old.ma_session_id and retained.reused
    published = await host.store.get_binding(host.slot)
    assert published is not None and published.config_revision == 0
    assert published.native_refs["session"] == old.ma_session_id


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
@pytest.mark.parametrize("defect", ["provider", "profile", "registration"])
async def test_invalid_default_pin_refuses_before_selecting_a_new_provider(
    selector_host, monkeypatch, defect
):
    host = selector_host
    await host.prepare("thread")
    await host.change(BackendConfig(backend="openai", profile=PROFILE, model="gpt-6-luna"))
    binding = await host.store.get_binding(host.slot)
    assert binding is not None
    if defect == "registration":
        monkeypatch.setattr(
            channel_backend,
            "RUNNABLE_PROFILES",
            channel_backend.RUNNABLE_PROFILES - {binding.profile},
        )
    else:
        damaged = binding.model_copy(
            update={"provider": "openai"} if defect == "provider" else {"profile": PROFILE}
        )
        get_binding = host.store.get_binding

        async def corrupted(slot, **options):
            return damaged if slot == host.slot else await get_binding(slot, **options)

        monkeypatch.setattr(host.store, "get_binding", corrupted)
    before = (len(host.wire.requests), len(host.calls))
    with capture_logs() as logs, pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await host.prepare("thread")
    expected = (
        "retained_default_policy" if defect == "registration" else "retained_default_mismatch"
    )
    assert any(row.get("stage") == expected for row in logs)
    assert (len(host.wire.requests), len(host.calls)) == before


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_unavailable_agent_preference_cannot_block_a_retained_default_thread(
    selector_host, monkeypatch
):
    host = selector_host
    await host.prepare("thread")
    service, agent, actor = preference_for(host)
    await service.set_backend(agent, "openai", 0, actor)
    monkeypatch.setattr(
        channel_backend, "RUNNABLE_PROFILES", channel_backend.RUNNABLE_PROFILES - {PROFILE}
    )
    before = (len(host.wire.requests), len(host.calls))
    retained = await host.admit("thread")
    assert retained.backend_revision is None
    assert retained.backend_footer_profile == "anthropic.managed_agents"
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await host.admit("new-thread")
    assert (len(host.wire.requests), len(host.calls)) == before


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_explicit_channel_override_wins_over_an_unavailable_agent_preference(
    selector_host, monkeypatch
):
    host = selector_host
    service, agent, actor = preference_for(host)
    await service.set_backend(agent, "openai", 0, actor)
    override = await host.change(BackendConfig())
    monkeypatch.setattr(
        channel_backend, "RUNNABLE_PROFILES", channel_backend.RUNNABLE_PROFILES - {PROFILE}
    )
    prepared = await host.prepare("thread")
    assert prepared.admission.backend_revision == override
    assert prepared.admission.backend_footer_profile == "anthropic.managed_agents"
    assert prepared.session_ref is None
    assert host.wire.requests == []
    binding = await host.store.get_binding(host.slot)
    assert binding is not None and binding.config_revision == override.local


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
@pytest.mark.parametrize("target", ["anthropic", "openai", "gemini"])
async def test_a_same_named_resource_cannot_impersonate_the_source_of_a_preference(
    selector_host, target
):
    host = selector_host
    service, agent, actor = preference_for(host)
    namesake = agent.model_copy(update={"agent_id": uuid.uuid4()})
    await service.set_backend(namesake, target, 0, actor)
    selected = await host.admit("new-thread")
    assert selected.backend_revision is None
    assert selected.backend_revision_origin is None
    assert selected.backend_footer_profile is None
    assert host.wire.requests == []
    assert host.created == []
    assert not any(req.url.path.endswith("/events") for req in host.calls)


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
@pytest.mark.parametrize("target", ["openai", "gemini"])
async def test_private_dm_does_not_silently_ignore_an_explicit_native_agent_preference(
    selector_host, target, monkeypatch
):
    host = selector_host
    service, agent, actor = preference_for(host)
    await service.set_backend(agent, target, 0, actor)
    unrunnable(monkeypatch, target)
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await host.admit("dm-thread", is_dm=True)
    async with host.sessions() as db:
        legacy_revision, _ = await mux_state.latest_config_revision_and_sharing(
            db, REVISION.channel
        )
        assert legacy_revision is None
    assert host.wire.requests == []
    assert host.created == []


async def test_missing_retained_provider_registration_refuses_before_any_provider_effect(
    selector_host, monkeypatch
):
    host = selector_host
    await host.change()
    before = (len(host.wire.requests), len(host.calls))
    monkeypatch.setattr(
        channel_backend, "RUNNABLE_PROFILES", channel_backend.RUNNABLE_PROFILES - {PROFILE}
    )
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await host.prepare("thread")
    assert (len(host.wire.requests), len(host.calls)) == before
    assert host.created == []


@pytest.mark.parametrize("defect", ["missing", "provider", "profile", "revision", "channel"])
async def test_missing_or_mismatched_retained_revision_refuses_before_provider_effect(
    selector_host, monkeypatch, defect
):
    host = selector_host
    await host.change()
    before = (len(host.wire.requests), len(host.calls))
    retained = REVISION
    if defect == "provider":
        retained = REVISION.model_copy(update={"backend": "anthropic"})
    elif defect == "profile":
        retained = REVISION.model_copy(update={"profile": "gemini.inline_reuse"})
    elif defect == "revision":
        retained = REVISION.model_copy(update={"local": 2})
    elif defect == "channel":
        retained = REVISION.model_copy(
            update={"channel": REVISION.channel.model_copy(update={"channel_id": "foreign"})}
        )

    async def read(db, channel, local):
        assert channel == REVISION.channel and local == 1
        return None if defect == "missing" else retained

    monkeypatch.setattr(mux_state, "get_config_revision", read)
    with capture_logs() as logs, pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await host.prepare("thread")
    expected = "retained_revision_lookup" if defect == "missing" else "retained_binding_mismatch"
    assert any(row.get("stage") == expected for row in logs)
    assert (len(host.wire.requests), len(host.calls)) == before
    assert host.created == []


@pytest.mark.parametrize("defect", ["account", "thread"])
async def test_foreign_binding_is_refused_before_retained_config_or_provider_io(
    selector_host, monkeypatch, defect
):
    host = selector_host
    binding = await host.store.get_binding(host.slot)
    assert binding is not None
    if defect == "account":
        binding = binding.model_copy(update={"legacy_account_id": "foreign"})
    else:
        binding = binding.model_copy(
            update={"thread": binding.thread.model_copy(update={"thread_id": "foreign"})}
        )
    await host.change()
    before = (len(host.wire.requests), len(host.calls))

    async def read(slot, **_):
        assert slot == host.slot
        return binding

    async def forbidden(*args):
        raise AssertionError("foreign binding reached config read")

    monkeypatch.setattr(host.store, "get_binding", read)
    monkeypatch.setattr(mux_state, "get_config_revision", forbidden)
    with pytest.raises(ScopeViolation, match="authorized thread"):
        await host.prepare("thread")
    assert (len(host.wire.requests), len(host.calls)) == before


async def test_unconfigured_admission_does_not_read_native_bindings(selector_host, monkeypatch):
    host = selector_host
    await host.change()

    async def forbidden(*args):
        raise AssertionError("unconfigured admission read a native binding")

    monkeypatch.setattr(host.store, "get_binding", forbidden)
    monkeypatch.setattr(channel_backend, "load_backend_agent", forbidden)
    monkeypatch.setattr(channel_backend, "current_agent_backend", forbidden)
    monkeypatch.setattr(channel_backend, "resolve_turn_backend", forbidden)
    current = await admit_impl(
        replace(host.deps, channel_backends=False),
        origin="chat",
        tenant_id=TENANT,
        requester_org=RequesterOrg.HOST,
        platform="slack",
        external_user_id="caller",
        event_role_ids=None,
        channel_id="channel",
        thread_id="thread",
        now=datetime.now(UTC),
    )
    assert current.backend_revision is None
    assert host.created == []


async def test_another_caller_never_selects_the_private_native_binding(selector_host):
    host = selector_host
    other = uuid.UUID(int=4410)
    from daimon.core.stores.tenants import get_tenant

    async with host.deps.sessionmaker.begin() as db:
        tenant = await get_tenant(db, TENANT)
        assert tenant is not None
        account = await make_account(db, tenant=tenant, id=other)
        await make_platform_principal(
            db, platform="slack", external_id="other", tenant=tenant, account=account
        )
    latest = await host.change()
    before = len(host.wire.requests)
    current = await admit_impl(
        host.deps,
        origin="chat",
        tenant_id=TENANT,
        requester_org=RequesterOrg.HOST,
        platform="slack",
        external_user_id="other",
        event_role_ids=None,
        channel_id="channel",
        thread_id="thread",
        now=datetime.now(UTC),
    )
    assert current.account_id == other and current.backend_revision == latest
    prepared = await bind_session(
        host.deps,
        current,
        tenant_id=TENANT,
        platform="slack",
        external_user_id="other",
        thread_id="thread",
        session_account_id=other,
        reuse_existing=True,
    )
    assert prepared.ma_session_id != host.native.ma_session_id
    assert len(host.wire.requests) == before
    assert host.created == [prepared.ma_session_id]
    binding = await host.store.get_binding(host.slot)
    assert binding is not None and binding.native_refs["session"] == host.native.ma_session_id


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_channel_clear_inherits_the_actual_agent_identity_and_keeps_old_channel_pin(
    selector_host, monkeypatch
):
    host = selector_host
    service, agent, actor = preference_for(host)
    await service.set_backend(agent, "openai", 0, actor)
    unrunnable(monkeypatch, "openai")
    explicit = await host.change(BackendConfig())
    original = await host.prepare("thread")
    async with host.sessions.begin() as db:
        cleared = await channel_backend.clear_channel_backend(db, REVISION.channel)
    retained = await host.admit("thread")
    assert retained.backend_revision == explicit
    assert retained.backend_revision_origin == "channel"
    assert retained.backend_footer_profile == "anthropic.managed_agents"
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await host.admit("new-thread")
    async with host.sessions() as db:
        legacy_revision, _ = await mux_state.latest_config_revision_and_sharing(
            db, REVISION.channel
        )
        assert legacy_revision == cleared
        assert await mux_state.next_config_local(db, REVISION.channel) == cleared.local + 1
    binding = await host.store.get_binding(host.slot)
    assert binding is not None and binding.native_refs["session"] == original.ma_session_id
    assert host.wire.requests == []


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_agent_selection_projects_the_already_authorized_source_without_an_extra_read(
    selector_host,
    monkeypatch,
):
    host = selector_host
    service, agent, actor = preference_for(host)
    await service.set_backend(agent, "openai", 0, actor)
    project = channel_backend.load_backend_agent
    projections = []

    async def capture(*args, **kwargs):
        source = kwargs["actual_agent"]
        assert source.id == "ag_parity_test"
        before = len(host.calls)
        resolved = await project(*args, **kwargs)
        assert len(host.calls) == before
        projections.append(resolved.agent_id)
        return resolved

    monkeypatch.setattr(channel_backend, "load_backend_agent", capture)
    unrunnable(monkeypatch, "openai")
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await host.admit("new-thread")
    assert projections == [agent.agent_id]
    assert host.wire.requests == []
    assert host.created == []


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_historical_handoff_name_does_not_override_the_room_answer(
    selector_host,
):
    from daimon.core.stores.thread_agent_bindings import create_binding

    host = selector_host
    service, agent, actor = preference_for(host)
    await service.set_backend(agent, "anthropic", 0, actor)
    async with host.sessions.begin() as db:
        await create_binding(
            db,
            tenant_id=TENANT,
            platform="slack",
            parent_channel_id="channel",
            thread_id="handoff-thread",
            responder_ma_agent_id="ag_parity_test",
            responder_name="historical-display-name",
            kind="handoff",
        )
    selected = await host.admit("handoff-thread")
    assert selected.config.agent_name == "test-agent"
    assert selected.agent.id == "ag_parity_test"
    assert selected.backend_revision is not None
    assert selected.backend_revision.backend == "anthropic"
    assert selected.backend_revision_origin == "agent"
    assert host.wire.requests == []
    assert host.created == []


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
@pytest.mark.parametrize("target", ["openai", "gemini"])
async def test_refused_agent_selection_leaves_no_revision_for_a_rollback_reader(
    selector_host, target, monkeypatch
):
    host = selector_host
    service, agent, actor = preference_for(host)
    await service.set_backend(agent, target, 0, actor)
    unrunnable(monkeypatch, target)
    async with host.sessions() as db:
        before = await mux_state.latest_config_revision_and_sharing(db, REVISION.channel)
        next_local = await mux_state.next_config_local(db, REVISION.channel)
    for thread in ("new-one", "new-two"):
        with pytest.raises(AdmissionDenied, match="backend_unsupported"):
            await host.prepare(thread)
    async with host.sessions() as db:
        assert await mux_state.latest_config_revision_and_sharing(db, REVISION.channel) == before
        assert before[0] is None
        assert await mux_state.next_config_local(db, REVISION.channel) == next_local
        assert await channel_backend.current_backend(db, REVISION.channel) is None
    assert host.wire.requests == []
    assert host.created == []
    assert not any(req.url.path.endswith("/events") for req in host.calls)


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_a_confirmed_release_moves_this_thread_to_the_new_provider_with_a_fresh_session(
    selector_host,
):
    from daimon.core.thread_release import request_thread_release
    from mux.state.store import ERA_REF

    host = selector_host
    first = await host.prepare("thread")
    before = await host.store.get_binding(host.slot)
    assert before is not None and before.provider == "anthropic"
    latest = await host.change(BackendConfig(backend="openai", profile=PROFILE, model="gpt-6-luna"))
    stays = await host.prepare("thread")
    assert stays.ma_session_id == first.ma_session_id and stays.session_ref is None

    seen = await host.store.get_binding(host.slot, include_released=True)
    async with host.sessions.begin() as db:
        await request_thread_release(
            db, host.slot, generation=seen.generation, now=datetime.now(UTC)
        )
    moved = await host.prepare("thread")
    assert moved.admission.backend_revision == latest
    assert moved.session_ref is not None and moved.session_ref.provider == "openai"
    after = await host.store.get_binding(host.slot)
    assert after is not None and after.provider == "openai"
    # The same slot identity, through the compare-and-swap, never in place.
    assert after.id == before.id and after.generation == before.generation + 2
    assert after.native_refs.get(ERA_REF) == f":g{before.generation + 1}"
    assert after.native_refs["session"] != first.ma_session_id
    again = await host.prepare("thread")
    assert again.session_ref == moved.session_ref and again.reused


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_a_release_requested_before_the_binding_moved_is_never_applied(selector_host):
    from daimon.core.thread_release import request_thread_release

    host = selector_host
    first = await host.prepare("thread")
    seen = await host.store.get_binding(host.slot, include_released=True)
    async with host.sessions.begin() as db:
        await request_thread_release(
            db, host.slot, generation=seen.generation, now=datetime.now(UTC)
        )
    current = await host.store.get_binding(host.slot)
    # Another turn rebinds the slot after the confirmation saw it.
    moved = current.model_copy(update={"generation": current.generation + 1})
    await host.store.put_binding(moved, expected_generation=current.generation)
    await host.change(BackendConfig(backend="openai", profile=PROFILE, model="gpt-6-luna"))
    stays = await host.prepare("thread")
    assert stays.ma_session_id == first.ma_session_id and stays.session_ref is None
    assert await host.store.get_binding(host.slot) == moved


async def _request_release(host):
    from daimon.core.thread_release import request_thread_release

    seen = await host.store.get_binding(host.slot, include_released=True)
    async with host.sessions.begin() as db:
        await request_thread_release(
            db, host.slot, generation=seen.generation if seen else 0, now=datetime.now(UTC)
        )
    return seen


async def _apply(host):
    from daimon.core.thread_release import apply_thread_release

    return await apply_thread_release(
        host.sessions,
        host.store,
        host.slot,
        tenant_id=TENANT,
        account_id=ACCOUNT,
        now=datetime.now(UTC),
    )


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_a_refused_turn_leaves_the_release_for_the_next_one(selector_host, monkeypatch):
    from daimon.core.thread_release import pending_releases
    from daimon.core.turn import admission

    host = selector_host
    await host.prepare("thread")
    seen = await _request_release(host)

    async def refuse(*args, **kwargs):
        raise AdmissionDenied(reason="backend_unsupported")

    # Any refusal after the release is found (access, balance, provider).
    monkeypatch.setattr(admission, "load_access_policy", refuse)
    with pytest.raises(AdmissionDenied):
        await host.prepare("thread")
    assert await host.store.get_binding(host.slot) == seen, "nothing was released"
    async with host.sessions() as db:
        assert len(await pending_releases(db, tenant_id=TENANT)) == 1


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_a_release_interrupted_after_its_binding_write_is_finished_not_redone(
    selector_host,
):
    from daimon.core.thread_release import pending_releases
    from mux.state.store import released_successor

    host = selector_host
    await host.prepare("thread")
    seen = await _request_release(host)
    # The binding write committed, then the request's transaction failed.
    await host.store.put_binding(released_successor(seen), expected_generation=seen.generation)
    assert await _apply(host) is True
    after = await host.store.get_binding(host.slot, include_released=True)
    assert after.generation == seen.generation + 1
    async with host.sessions() as db:
        assert await pending_releases(db, tenant_id=TENANT) == []


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
@pytest.mark.parametrize("slot_state", ["unbound", "retained", "released"])
async def test_new_room_answer_uses_normal_provider_retention_and_confirmed_release(
    selector_host, slot_state
):
    from daimon.core.scope import ChannelScopeRef
    from daimon.core.stores.scoped_config_write import set_fields
    from daimon.core.stores.task_continuations import list_pending_continuations
    from daimon.core.thread_release import pending_releases, request_thread_release
    from daimon.testing.ma_models import ma_agent

    host = selector_host
    if slot_state != "unbound":
        await host.prepare("thread")
    before = await host.store.get_binding(host.slot)
    if slot_state == "unbound":
        assert before is None
    else:
        assert before is not None and before.provider == "anthropic"
    target_agent = ma_agent(id="ag_handover_target", name="handover-target", tenant_id=TENANT)
    host.handover_agents[target_agent.id] = target_agent
    from daimon.core.turn.prepare import admitted_session_scope
    from daimon.core.turn.runtime_manifest import capture_preparation_source

    # Configure the destination through today's consent path, including native
    # counterpart readback; a hand-over itself never grants source-capability drops.
    probe = await host.admit("preference-probe")
    probe = replace(
        probe,
        agent=target_agent,
        config=probe.config.model_copy(
            update={"agent_name": target_agent.name, "responder_ma_agent_id": target_agent.id}
        ),
    )
    now = datetime.now(UTC)
    request = ProviderPreparationRequest(
        host.deps,
        probe,
        admitted_session_scope(probe, tenant_id=TENANT, session_id="probe"),
        TENANT,
        "slack",
        "caller",
        "preference-probe",
        ACCOUNT,
        True,
        DEFAULT_MA_CAPABILITIES,
        None,
        now + timedelta(seconds=30),
        lambda: now,
    )
    target = await capture_preparation_source(request, fresh=True)

    async def capture(_agent):
        return await capture_preparation_source(request, fresh=True)

    service = channel_backend.AgentBackendService(
        host.sessions, enabled=True, capture_source=capture
    )
    actor = channel_backend.BackendActor(TENANT, ACCOUNT, Subject(is_admin=True))
    await service.preview(target, "openai")
    await service.set_backend(
        target,
        "openai",
        0,
        actor,
    )
    if slot_state == "released":
        async with host.sessions.begin() as db:
            await request_thread_release(
                db, host.slot, generation=before.generation, now=datetime.now(UTC)
            )
    async with host.sessions() as db:
        pending_before = await pending_releases(db, tenant_id=TENANT)
    async with host.sessions.begin() as db:
        await set_fields(
            db,
            tenant_id=TENANT,
            scope=ChannelScopeRef(tenant_id=TENANT, channel_id="channel"),
            agent_name=target_agent.name,
        )
    async with host.sessions() as db:
        assert await pending_releases(db, tenant_id=TENANT) == pending_before
        assert (
            await list_pending_continuations(
                db, tenant_id=TENANT, platform="slack", thread_id="thread"
            )
            == []
        )
    # A later message follows the room's new answer through ordinary admission.
    prepared = await host.prepare("thread")
    after = await host.store.get_binding(host.slot)
    assert after is not None
    assert prepared.admission.agent.id == target_agent.id
    assert after.provider == "openai"
    assert prepared.session_ref is not None
    if slot_state == "released":
        assert after.id == before.id
        assert after.generation == before.generation + 2
        assert after.native_refs["session"] != before.native_refs["session"]
    async with host.sessions() as db:
        assert await pending_releases(db, tenant_id=TENANT) == []


async def _change_room_agent(host):
    """Change the room's answer to a second agent; return its agent."""
    from daimon.core.scope import ChannelScopeRef
    from daimon.core.stores.scoped_config_write import set_fields
    from daimon.testing.ma_models import ma_agent

    other = ma_agent(id="ag_other_responder", name="other-responder", tenant_id=TENANT)
    host.handover_agents[other.id] = other
    async with host.sessions.begin() as db:
        await set_fields(
            db,
            tenant_id=TENANT,
            scope=ChannelScopeRef(tenant_id=TENANT, channel_id="channel"),
            agent_name=other.name,
        )
    return other


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_live_agent_selection_records_one_effective_revision(selector_host):
    host = selector_host
    service, agent, actor = preference_for(host)
    await service.set_backend(agent, "anthropic", 0, actor)

    first = await host.admit("first-fresh-thread")
    assert first.backend_revision is not None
    assert (
        first.backend_revision.local,
        first.backend_revision.backend,
        first.backend_revision.profile,
        first.backend_revision_origin,
    ) == (1, "anthropic", "anthropic.managed_agents", "agent")
    async with host.sessions() as db:
        assert await mux_state.config_origin(db, REVISION.channel, 1) == "agent"
        assert await mux_state.next_config_local(db, REVISION.channel) == 2

    second = await host.admit("another-fresh-thread")
    assert second.backend_revision == first.backend_revision
    async with host.sessions() as db:
        assert await mux_state.next_config_local(db, REVISION.channel) == 2


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_live_conversation_choice_keeps_record_validation(selector_host):
    host = selector_host
    agent_id = derive_agent_uuid(tenant_id=TENANT, ma_agent_id="ag_parity_test")
    choice = AgentBackendRevision(
        tenant_id=TENANT,
        agent_id=agent_id,
        local=1,
        backend="openai",
        profile=PROFILE,
        model="gpt-6-luna",
        agent_name="test-agent",
        digest="conversation-choice",
        preview_digest="conversation-choice",
        previous_local=None,
        created_at=datetime(2026, 12, 30, tzinfo=UTC),
    )
    async with host.sessions.begin() as db:
        await set_thread_model(
            db,
            tenant_id=TENANT,
            platform="slack",
            thread_id="chosen-thread",
            provider="openai",
            model="gpt-6-luna",
            agent_id=agent_id,
        )
        await put_thread_consent(db, platform="slack", thread_id="chosen-thread", revision=choice)

    with capture_logs() as logs, pytest.raises(AdmissionDenied) as raised:
        await host.admit("chosen-thread")
    assert (raised.value.reason, raised.value.cause, raised.value.provider) == (
        "backend_unsupported",
        "preparation_failed",
        "openai",
    )
    assert any(row.get("stage") == "preparation_counterpart" for row in logs)
    async with host.sessions() as db:
        assert await mux_state.config_origin(db, REVISION.channel, 1) is None


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_a_held_revision_runs_only_for_the_agent_it_was_made_for(selector_host):
    """When the room's answer changes, one agent's provider choice stays its own."""
    host = selector_host
    service, agent, actor = preference_for(host)
    await service.set_backend(agent, "anthropic", 0, actor)
    first = await host.prepare("thread")
    held = first.admission.backend_revision
    assert held is not None and first.admission.backend_revision_origin == "agent", held
    other = await _change_room_agent(host)
    changed = await host.admit("thread")
    assert changed.agent.id == other.id, "the thread answers as the new agent"
    assert changed.backend_revision is None, "the first agent's switch does not carry over"


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_routing_passes_over_a_revision_kept_for_another_agent_as_admission_does(
    selector_host,
):
    """A routine of another agent posting into a thread is routed where it is admitted."""
    if isinstance(selector_host.store, MemoryStateStore):
        pytest.skip("routing reads the bindings Postgres holds")
    host = selector_host
    service, agent, actor = preference_for(host)
    await service.set_backend(agent, "openai", 0, actor)
    first = await host.prepare("thread")
    assert first.session_ref is not None and first.session_ref.provider == "openai", first

    async def routed(agent_id: uuid.UUID) -> str:
        async with host.sessions() as db:
            return await channel_backend.effective_thread_backend(
                db,
                tenant_id=TENANT,
                platform="slack",
                channel_id="channel",
                thread_id="thread",
                caller_id="caller",
                agent_id=agent_id,
            )

    assert await routed(agent.agent_id) == "openai", "the agent's own thread keeps OpenAI"
    other = await _change_room_agent(host)
    changed = await host.admit("thread")
    assert changed.backend_revision is None, "admission selects afresh for the other agent"
    other_id = derive_agent_uuid(tenant_id=TENANT, ma_agent_id=other.id)
    assert await routed(other_id) == "anthropic", "routing agrees: not the first agent's OpenAI"


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_a_shared_thread_with_a_new_room_agent_leaves_the_first_agents_revision(
    selector_host,
):
    """A shared slot keeps the first agent's revision; the next agent must not inherit or trip on it."""
    if isinstance(selector_host.store, MemoryStateStore):
        pytest.skip("shared bindings are written to Postgres only")
    host = selector_host
    service, agent, actor = preference_for(host)
    await service.set_backend(
        agent, "anthropic", 0, actor, settings=AgentSettings(thread_mode="shared")
    )
    first = await host.prepare("thread")
    held = first.admission.backend_revision
    assert held is not None and first.admission.shared_owner is not None, "first turn is shared"
    shared_slot = Slot(thread=host.slot.thread)
    before = await host.store.get_binding(shared_slot)
    assert before is not None and before.config_revision == held.local, "slot binds A's revision"
    other = await _change_room_agent(host)
    changed = await host.prepare("thread")
    assert changed.admission.agent.id == other.id, "the thread answers as the new agent"
    assert changed.admission.backend_revision is None, "A's revision does not carry over to B"
    assert changed.admission.shared_owner is None, "B runs per caller, not on A's shared slot"
    after = await host.store.get_binding(shared_slot)
    assert after == before, "A's shared binding is left as it was"
    again = await host.prepare("thread")
    assert again.admission.agent.id == other.id and again.session_ref == changed.session_ref, (
        "B's next turn keeps its own session instead of selecting afresh each time"
    )


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_space_member_keeps_the_room_agents_shared_slot_across_name_spelling(
    selector_host,
) -> None:
    host = selector_host
    if isinstance(host.store, MemoryStateStore):
        pytest.skip("shared bindings are written to Postgres only")
    service, agent, actor = preference_for(host)
    await service.set_backend(
        agent, "anthropic", 0, actor, settings=AgentSettings(thread_mode="shared")
    )
    admission = await host.admit("thread")
    space_answer = replace(
        admission,
        config=admission.config.model_copy(
            update={"agent_name": "ＴＥＳＴ-ＡＧＥＮＴ", "answer_source": "space"}
        ),
    )
    shared = await _shared_thread(
        host.deps, space_answer, tenant_id=TENANT, platform="slack", thread_id="thread"
    )
    assert shared is not None, "the Space chose the same configured room agent"


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
async def test_a_shared_thread_with_a_new_room_agent_uses_its_own_switch(
    selector_host,
):
    """B's own provider switch applies after A's shared one, and keeps applying."""
    if isinstance(selector_host.store, MemoryStateStore):
        pytest.skip("shared bindings are written to Postgres only")
    host = selector_host
    service, agent, actor = preference_for(host)
    await service.set_backend(
        agent, "anthropic", 0, actor, settings=AgentSettings(thread_mode="shared")
    )
    await host.prepare("thread")
    other = await _change_room_agent(host)
    other_agent = channel_backend.BackendAgent(
        tenant_id=TENANT,
        agent_id=derive_agent_uuid(tenant_id=TENANT, ma_agent_id=other.id),
        name=other.name,
        configuration_digest="actual-offline-other",
        model="claude-sonnet-4-6",
    )
    await service.set_backend(other_agent, "anthropic", 0, actor)
    first = await host.prepare("thread")
    second = await host.prepare("thread")
    for turn in (first, second):
        revision = turn.admission.backend_revision
        assert revision is not None, "B runs a revision"
        async with host.sessions() as db:
            made_for = await mux_state.config_agent_id(db, revision.channel, revision.local)
        assert made_for == other_agent.agent_id, "B runs its own switched revision"
        assert turn.admission.backend_revision_origin == "agent", turn.admission
        assert turn.admission.shared_owner is None, "B is not pinned to A's shared slot"


@pytest.mark.parametrize("initial_backend", [None], indirect=True)
@pytest.mark.parametrize(
    ("capability", "support"), [("steer", "unsupported"), ("session_resources", "native")]
)
async def test_a_switched_agent_stays_on_its_provider_when_the_provider_gains_or_loses_capabilities(
    selector_host, monkeypatch, capability, support
):
    """No consent holds the switch to the capabilities of the day it was made: it applies as is."""
    from mux.profiles import PROFILES

    host = selector_host
    service, agent, actor = preference_for(host)
    await service.set_backend(agent, "openai", 0, actor)
    profile = PROFILES[PROFILE]
    assert profile.support_for(capability) != support, "the capability changes"
    monkeypatch.setitem(
        PROFILES,
        PROFILE,
        profile.model_copy(update={"support": {**profile.support, capability: support}}),
    )
    admitted = await host.admit("new-thread")
    revision = admitted.backend_revision
    assert revision is not None, "the turn runs on the switched provider, not Anthropic"
    assert (revision.backend, revision.profile) == ("openai", PROFILE), revision
    assert admitted.backend_revision_origin == "agent", admitted.backend_revision_origin
    assert admitted.backend_footer_profile == PROFILE, admitted.backend_footer_profile
