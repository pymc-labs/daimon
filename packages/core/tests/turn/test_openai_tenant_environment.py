"""A tenant's hosted OpenAI environment is created once, on its first real GPT root turn."""

import asyncio
import itertools
import json
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.turn import openai_deployment, openai_environment
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.notices import RefusalNouns, admission_refusal_text
from daimon.core.turn.openai_environment import (
    STALE_AFTER,
    environment_name,
    operation_key,
    tenant_environment,
)
from daimon.core.turn.prepare import ProviderPreparationRequest
from daimon.core.turn.runtime_defaults import DEFAULT_PROJECT
from mux.contracts.ids import Page, PageRequest, Provider, ResourceRef, Revision, Scope
from mux.contracts.resources import Environment, EnvironmentFilter, EnvironmentSpec
from mux.state.memory import MemoryStateStore
from mux.testing.drivers.anthropic.ma import MARouter

from .test_declared_drop_preparation import owned as owned
from .test_declared_drop_preparation import switched_request as switched_request

TENANT = "11111111-1111-4111-8111-111111111111"
PROJECT = "proj_test"
START = datetime(2026, 10, 23, 8, 0, tzinfo=UTC)


class Clock:
    def __init__(self) -> None:
        self.at = START

    def __call__(self) -> datetime:
        return self.at

    async def sleep(self, seconds: float) -> None:
        self.at += timedelta(seconds=seconds)
        await asyncio.sleep(0)


class FakeEnvironments:
    """`OpenAIEnvironments.create`/`list`, counting creates; a create may fail or block."""

    def __init__(self, *, fail: int = 0, gate: asyncio.Event | None = None) -> None:
        self.created: list[Environment] = []
        self.keys: list[str] = []
        # The project each port was built to name (`_environments`); None names none.
        self.projects: list[str | None] = []
        self.creates = 0
        self.fail = fail
        self.gate = gate

    def _environment(self, tenant_id: str, name: str) -> Environment:
        return Environment(
            ref=ResourceRef(
                id=f"envtmpl_{len(self.created) + 1}",
                kind="environment",
                provider="openai",
                account_scope_id=PROJECT,
                tenant_id=tenant_id,
                account_id="daimon-openai-environment",
            ),
            revision=Revision(local=1),
            spec=EnvironmentSpec(name=name),
            created_at=START,
        )

    async def create(self, scope: Scope, spec: EnvironmentSpec, *, key: str) -> Environment:
        assert scope.is_platform and key.startswith("openai_tenant_environment:")
        self.keys.append(key)
        self.creates += 1
        if self.gate is not None:
            await self.gate.wait()
        if self.fail:
            self.fail -= 1
            raise TimeoutError("no answer")
        made = self._environment(scope.tenant_id, spec.name)
        self.created.append(made)
        return made

    async def list(
        self, scope: Scope, *, filters: EnvironmentFilter, page: PageRequest
    ) -> Page[Environment]:
        assert scope.is_platform
        return Page(data=tuple(self.created))

    def port(self, key: str, clients: object, project: str | None) -> "FakeEnvironments":
        """Stands in for `openai_deployment._environments`, noting the project it names."""
        self.projects.append(project)
        return self


DEPLOYMENT = "example-staging"
PRODUCTION = "example-prod"


async def _get(store, environments, clock, tenant_id=TENANT, deployment=DEPLOYMENT):
    return await tenant_environment(
        store,
        environments,
        tenant_id=tenant_id,
        project=PROJECT,
        deployment=deployment,
        now=clock,
        sleep=clock.sleep,
    )


async def test_the_first_turn_creates_it_and_every_later_turn_reuses_it():
    store, environments, clock = MemoryStateStore(), FakeEnvironments(), Clock()
    first = await _get(store, environments, clock)
    assert await _get(store, environments, clock) == first
    assert environments.creates == 1
    assert environments.created[0].spec.name == environment_name(DEPLOYMENT, TENANT)


async def test_tenants_never_share_an_environment():
    store, environments, clock = MemoryStateStore(), FakeEnvironments(), Clock()
    other = "22222222-2222-4222-8222-222222222222"
    assert await _get(store, environments, clock) != await _get(
        store, environments, clock, tenant_id=other
    )
    assert environments.creates == 2


async def test_concurrent_first_turns_create_exactly_one():
    gate = asyncio.Event()
    store, environments, clock = MemoryStateStore(), FakeEnvironments(gate=gate), Clock()
    turns = [asyncio.create_task(_get(store, environments, clock)) for _ in range(5)]
    await asyncio.sleep(0)
    gate.set()
    ids = await asyncio.gather(*turns)
    assert environments.creates == 1
    assert len(set(ids)) == 1


async def test_a_failed_create_refuses_plainly_and_is_never_resent_blindly():
    store, environments, clock = MemoryStateStore(), FakeEnvironments(fail=1), Clock()
    with pytest.raises(AdmissionDenied) as refused:
        await _get(store, environments, clock)
    assert refused.value.reason == "provider_setup_pending"
    # The create's outcome is unknown: a turn soon after waits, then refuses again.
    with pytest.raises(AdmissionDenied):
        await _get(store, environments, clock)
    assert environments.creates == 1
    # Once it's older than any in-flight request, reconciling proves it absent: create again.
    clock.at += STALE_AFTER
    environment_id = await _get(store, environments, clock)
    assert environments.creates == 2
    assert await _get(store, environments, clock) == environment_id


async def test_a_create_that_landed_after_a_timeout_is_reconciled_not_duplicated():
    store, clock = MemoryStateStore(), Clock()
    environments = FakeEnvironments(fail=1)
    with pytest.raises(AdmissionDenied):
        await _get(store, environments, clock)
    # OpenAI did make it, after all.
    landed = environments._environment(TENANT, environment_name(DEPLOYMENT, TENANT))
    environments.created.append(landed)
    clock.at += STALE_AFTER
    assert await _get(store, environments, clock) == landed.ref.id
    assert environments.creates == 1


def test_the_refusal_copy_says_to_try_again():
    nouns = RefusalNouns(scope="server", admin="a server admin", billing="/billing")
    text = admission_refusal_text("provider_setup_pending", nouns)
    assert text == "Couldn't set up GPT for this server yet.\n\nTry again shortly."


# Through a real turn's preparation, on Postgres.


@pytest.fixture
def provisioning(switched_request, monkeypatch, tmp_path):
    request, *_ = switched_request
    request = replace(
        request,
        deps=replace(request.deps, state_store=PostgresStateStore(request.deps.sessionmaker)),
        openai_environment_id=None,  # not made yet
    )
    environments = FakeEnvironments()
    monkeypatch.setattr(openai_deployment, "_environments", environments.port)
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "offline-key")
    monkeypatch.setattr(openai_deployment, "_deployment_id", AsyncMock(return_value=DEPLOYMENT))
    manifest = tmp_path / "runtime.json"
    manifest.write_text("[]")
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(manifest))
    return request, environments, manifest


async def test_a_gpt_root_turn_on_a_tenant_with_no_row_gets_its_environment(provisioning):
    request, environments, _ = provisioning
    assert request.admission.backend_revision.profile == "openai.persistent_workspace"
    prepared = await openai_deployment.prepare_tenant_environment(request)
    again = await openai_deployment.prepare_tenant_environment(request)
    assert prepared.openai_environment_id == again.openai_environment_id == "envtmpl_1"
    assert environments.creates == 1
    # Recorded under the code defaults' own label, like the row that will use it.
    assert environments.keys == [operation_key(DEFAULT_PROJECT)]


async def test_concurrent_first_gpt_turns_on_postgres_create_exactly_one(provisioning):
    request, environments, _ = provisioning
    prepared = await asyncio.gather(
        *(openai_deployment.prepare_tenant_environment(request) for _ in range(4))
    )
    assert {item.openai_environment_id for item in prepared} == {"envtmpl_1"}
    assert environments.creates == 1


async def test_a_tenant_with_its_own_init_row_keeps_it(provisioning):
    request, environments, manifest = provisioning
    revision = request.admission.backend_revision
    manifest.write_text(
        json.dumps(
            [
                {
                    "profile": "openai.persistent_workspace",
                    "tenant_id": request.scope.tenant_id,
                    "platform": "*",
                    "channel_id": "*",
                    "account_id": "*",
                    "configuration_grant": {
                        "profiles": ["openai.persistent_workspace"],
                        "models": [revision.model or "gpt-6-luna"],
                        "thread_modes": ["per_caller", "shared"],
                        "requires": {},
                    },
                    "project": "proj_operator",
                    # The tenant-wide template `daimon openai init` + an operator
                    # install today, with its own environment (as on staging).
                    "root_materialization": True,
                    "spend_limit_usd_cents": 50,
                    "environment_id": "envtmpl_operator",
                    "api_key_env": "DAIMON_CHANNEL_OPENAI_KEY",
                }
            ]
        )
    )
    assert await openai_deployment.prepare_tenant_environment(request) is request
    assert environments.creates == 0


async def test_a_tenant_row_scoped_elsewhere_provisions_nothing(provisioning):
    """The operator configured this profile, just not for this channel: selection never
    falls back to the code defaults there, so no environment is made for them."""
    request, environments, manifest = provisioning
    revision = request.admission.backend_revision
    manifest.write_text(
        json.dumps(
            [
                {
                    "profile": "openai.persistent_workspace",
                    "tenant_id": request.scope.tenant_id,
                    "platform": "*",
                    "channel_id": "another-channel",
                    "account_id": "*",
                    "configuration_grant": {
                        "profiles": ["openai.persistent_workspace"],
                        "models": [revision.model or "gpt-6-luna"],
                        "thread_modes": ["per_caller"],
                        "requires": {},
                    },
                    "project": "proj_operator",
                    "root_materialization": True,
                    "spend_limit_usd_cents": 50,
                    "environment_id": "envtmpl_operator",
                    "api_key_env": "DAIMON_CHANNEL_OPENAI_KEY",
                }
            ]
        )
    )
    assert revision.channel.channel_id != "another-channel"
    assert await openai_deployment.prepare_tenant_environment(request) is request
    assert environments.creates == 0


async def test_an_install_without_an_openai_key_provisions_nothing(provisioning, monkeypatch):
    request, environments, _ = provisioning
    monkeypatch.delenv("DAIMON_CHANNEL_OPENAI_KEY")
    assert await openai_deployment.prepare_tenant_environment(request) is request
    assert environments.creates == 0


async def test_the_operation_record_never_holds_the_key(provisioning):
    request, _, _ = provisioning
    await openai_deployment.prepare_tenant_environment(request)
    record = await request.deps.state_store.get_operation(
        openai_environment.operation_scope(request.scope.tenant_id),
        operation_key(DEFAULT_PROJECT),
    )
    assert record is not None and record.operation.status == "processed"
    assert "offline-key" not in json.dumps(record.model_dump(mode="json"))


async def test_a_named_project_gets_its_own_environment_beside_the_labelled_one(provisioning):
    """Once the deployment names its OpenAI project, a tenant recorded under the fixed
    label gets a fresh environment there; the labelled record stays, and serves again
    if the name is taken away."""
    request, environments, _ = provisioning
    named = replace(request, deps=replace(request.deps, openai_project="proj_new"))
    looked_up = openai_deployment._deployment_id

    labelled = await openai_deployment.prepare_tenant_environment(request)
    moved = await openai_deployment.prepare_tenant_environment(named)
    again = await openai_deployment.prepare_tenant_environment(named)
    back = await openai_deployment.prepare_tenant_environment(request)

    assert labelled.openai_environment_id == back.openai_environment_id == "envtmpl_1", (
        "unset, the labelled environment serves, before and after"
    )
    assert moved.openai_environment_id == again.openai_environment_id == "envtmpl_2", (
        "the named project gets its own environment, made once"
    )
    assert environments.keys == [operation_key(DEFAULT_PROJECT), operation_key("proj_new")], (
        "each is recorded under its own project"
    )
    assert environments.projects == [None, "proj_new", "proj_new", None], (
        "the environment calls name the project only while it is set"
    )
    assert [call.args[1] for call in looked_up.await_args_list] == [
        DEFAULT_PROJECT,
        "proj_new",
        "proj_new",
        DEFAULT_PROJECT,
    ], "the deployment's name part is read for the same project"
    old = await request.deps.state_store.get_operation(
        openai_environment.operation_scope(request.scope.tenant_id),
        operation_key(DEFAULT_PROJECT),
    )
    assert old is not None and old.result == {"environment_id": "envtmpl_1"}, (
        "the labelled record is left as it was"
    )


async def test_concurrent_reconciles_never_create_a_duplicate():
    store, environments, clock = MemoryStateStore(), FakeEnvironments(fail=1), Clock()
    with pytest.raises(AdmissionDenied):
        await _get(store, environments, clock)
    clock.at += STALE_AFTER
    scope = openai_environment.operation_scope(TENANT)
    stale = await store.get_operation(scope, operation_key(PROJECT))
    assert stale is not None and stale.operation.status == "outcome_unknown"
    # T1 reconciles (absent), claims and creates.
    created = await _get(store, environments, clock)
    # T2 listed before T1's create landed: its late "absent" must not reset T1's outcome.
    late = await openai_environment._reconcile(
        store,
        FakeEnvironments(),
        stale,
        scope,
        TENANT,
        environment_name(DEPLOYMENT, TENANT),
        clock,
    )
    assert late.operation.status == "processed"
    assert await _get(store, environments, clock) == created
    assert environments.creates == 2  # the failed first try and T1's; never a third


async def test_a_late_create_returns_the_recorded_id_not_its_own():
    gate = asyncio.Event()
    store, clock = MemoryStateStore(), Clock()
    slow = FakeEnvironments(gate=gate)
    first = asyncio.create_task(_get(store, slow, clock))
    await asyncio.sleep(0)
    # Meanwhile the operation was settled (e.g. by a reconcile) with another id.
    scope = openai_environment.operation_scope(TENANT)
    await store.advance_operation(
        scope,
        operation_key(PROJECT),
        "processed",
        now=clock(),
        fence=None,
        result={"environment_id": "envtmpl_recorded"},
    )
    gate.set()
    assert await first == "envtmpl_recorded"


async def test_a_settled_tenant_reads_without_beginning_an_operation():
    store, environments, clock = MemoryStateStore(), FakeEnvironments(), Clock()
    first = await _get(store, environments, clock)

    async def no_begin(*_args, **_kwargs):
        raise AssertionError("a settled tenant took the operation's row lock")

    store.begin_operation = no_begin  # type: ignore[method-assign]
    assert await _get(store, environments, clock) == first


async def test_another_deployment_never_adopts_this_ones_environment():
    store, clock = MemoryStateStore(), Clock()
    environments = FakeEnvironments(fail=1)
    production = MemoryStateStore()
    with pytest.raises(AdmissionDenied):
        await _get(store, environments, clock)
    # Staging's environment exists in the shared project; production's create failed too.
    environments.created.append(
        environments._environment(TENANT, environment_name(DEPLOYMENT, TENANT))
    )
    environments.fail = 1
    with pytest.raises(AdmissionDenied):
        await _get(production, environments, clock, deployment=PRODUCTION)
    clock.at += STALE_AFTER
    mine = await _get(production, environments, clock, deployment=PRODUCTION)
    assert mine != "envtmpl_1"  # production made its own, never staging's
    assert environments.created[-1].spec.name == environment_name(PRODUCTION, TENANT)


async def test_the_setup_refusal_reaches_the_person_through_preparation(provisioning, monkeypatch):
    from daimon.core.turn.runtime_manifest import read_preparation_counterpart
    from daimon.core.turn.runtimes import build_channel_runtime, scope_channel_runtimes

    request, environments, _ = provisioning
    environments.fail = 1
    request = replace(
        request,
        now=lambda: datetime.now(UTC),
        deadline=datetime.now(UTC) + timedelta(seconds=60),
        deps=replace(request.deps, turn_runtimes={}, turn_runtime_factory=build_channel_runtime),
    )
    request, _ = scope_channel_runtimes(request)
    with pytest.raises(AdmissionDenied) as refused:
        await read_preparation_counterpart(request)
    assert refused.value.reason == "provider_setup_pending"
    assert environments.creates == 1


# End to end: a fresh tenant (no runtime-file rows) runs its agent's GPT turns.


@pytest.fixture
async def fresh_tenant(db_clean, switched_request, monkeypatch, tmp_path):
    from daimon.core.turn.prepare import admitted_session_scope
    from daimon.core.turn.runtime_defaults import DEFAULT_PROJECT
    from daimon.core.turn.runtimes import build_channel_runtime

    from .test_openai_full_source import FullWire
    from .test_openai_runtime_transport import clients_for

    request, *_ = switched_request
    sessions = request.deps.sessionmaker
    request = replace(
        request,
        scope=admitted_session_scope(
            request.admission, tenant_id=request.tenant_id, session_id="preparation"
        ),
        now=lambda: datetime.now(UTC),
        deadline=datetime.now(UTC) + timedelta(seconds=60),
        deps=replace(
            request.deps,
            state_store=PostgresStateStore(sessions),
            turn_runtimes={},
            turn_runtime_factory=build_channel_runtime,
        ),
    )
    wire = FullWire(request.scope.tenant_id)
    clients = clients_for(monkeypatch, wire.handle)
    manifest = tmp_path / "runtime.json"
    manifest.write_text("[]")  # the operator installed nothing for this tenant
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(manifest))
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "offline")
    monkeypatch.setattr(openai_deployment, "_deployment_id", AsyncMock(return_value=DEPLOYMENT))

    class NativeTemplate(FakeEnvironments):
        def _environment(self, tenant_id: str, name: str) -> Environment:
            made = super()._environment(tenant_id, name)
            ref = made.ref.model_copy(
                update={"id": "native-template", "account_scope_id": DEFAULT_PROJECT}
            )
            return made.model_copy(update={"ref": ref})

    environments = NativeTemplate()
    monkeypatch.setattr(openai_deployment, "_environments", environments.port)
    yield request, wire, environments
    await request.deps.provider_clients.aclose()
    assert all(client.is_closed() for client in clients)


async def _gpt_turn(request, index):
    """One GPT turn in the thread, through the real preparation and run; the first starts it."""
    from daimon.core.turn.prepare import bind_session_impl
    from daimon.core.turn.run import run_prepared_turn
    from daimon.testing.turn_fakes import RecordingLifecycle

    prepared = await bind_session_impl(
        request.deps,
        request.admission,
        tenant_id=request.tenant_id,
        platform=request.platform,
        external_user_id=request.external_user_id,
        thread_id=request.thread_id,
        session_account_id=request.session_account_id,
        reuse_existing=index != 0,
    )
    assert prepared.session_ref.provider == "openai", "the turn runs on OpenAI"

    async def no_recovery():
        pytest.fail("the turn changed its admitted source/session")

    outcome = await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=request.tenant_id,
        platform=request.platform,
        thread_id=request.thread_id,
        external_user_id=request.external_user_id,
        user_message="Question",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=no_recovery,
        recovery_lifecycle=lambda _: RecordingLifecycle(),
        operation_key=f"fresh:{index}",
    )
    assert outcome.state.error is None and not outcome.recovered, "the turn completes"
    return prepared


async def test_a_fresh_tenants_gpt_turns_run_on_its_provisioned_environment(fresh_tenant):
    from .test_openai_agent_template import agent_creates

    request, wire, environments = fresh_tenant
    for index in range(2):
        await _gpt_turn(request, index)
    assert environments.creates == 1, "the tenant's environment is created once"
    assert environments.created[0].spec.name == environment_name(
        DEPLOYMENT, request.scope.tenant_id
    )
    assert len(agent_creates(wire)) == 1
    assert wire.posts[0]["environment"]["environment_template_id"] == "native-template"
    assert {r.headers.get("OpenAI-Project") for r in wire.requests} == {None}, (
        "unset, no call names a project: the key's default project applies"
    )


# Saved ID, target, destination, place choice, sandbox pin, check verdict, fire outcome.
# For the unsavable rows, the last column identifies the write the fixture cannot make.
_JOB_FIRE_EXPECTATIONS = """\
current anthropic channel off off listed ran
current anthropic channel off on listed ran
current anthropic channel on off listed ran
current anthropic channel on on listed ran
current anthropic pinned off off breaks backend_unsupported
current anthropic pinned off on breaks backend_unsupported
current anthropic pinned on off breaks sandbox_required
current anthropic pinned on on breaks sandbox_required
current anthropic cleared off off listed ran
current anthropic cleared off on listed ran
current anthropic cleared on off listed ran
current anthropic cleared on on listed ran
current anthropic thread off off unknown ran
current anthropic thread off on unknown ran
current anthropic thread on off unknown ran
current anthropic thread on on unknown ran
current anthropic dm off off unknown ran
current anthropic dm off on unknown ran
current anthropic dm on off unknown ran
current anthropic dm on on unknown ran
current openai channel off off breaks backend_unsupported
current openai channel off on breaks backend_unsupported
current openai channel on off breaks sandbox_required
current openai channel on on unknown ran
current openai pinned off off breaks backend_unsupported
current openai pinned off on breaks backend_unsupported
current openai pinned on off breaks sandbox_required
current openai pinned on on unknown backend_unsupported
current openai cleared off off breaks backend_unsupported
current openai cleared off on breaks backend_unsupported
current openai cleared on off breaks sandbox_required
current openai cleared on on unknown ran
current openai thread off off unknown ran
current openai thread off on unknown ran
current openai thread on off unknown ran
current openai thread on on unknown ran
current openai dm off off unknown ran
current openai dm off on unknown ran
current openai dm on off unknown private_provider
current openai dm on on unknown private_provider
current gemini channel off off breaks backend_unsupported
current gemini channel off on breaks backend_unsupported
current gemini channel on off listed ran
current gemini channel on on listed ran
current gemini pinned off off breaks backend_unsupported
current gemini pinned off on breaks backend_unsupported
current gemini pinned on off breaks sandbox_required
current gemini pinned on on breaks sandbox_required
current gemini cleared off off breaks backend_unsupported
current gemini cleared off on breaks backend_unsupported
current gemini cleared on off listed ran
current gemini cleared on on listed ran
current gemini thread off off unknown ran
current gemini thread off on unknown ran
current gemini thread on off unknown ran
current gemini thread on on unknown ran
current gemini dm off off unknown ran
current gemini dm off on unknown ran
current gemini dm on off unknown private_provider
current gemini dm on on unknown private_provider
current selfhosted channel off off cannot_save target_save
current selfhosted channel off on cannot_save target_save
current selfhosted channel on off cannot_save target_save
current selfhosted channel on on cannot_save target_save
current selfhosted pinned off off cannot_save target_save
current selfhosted pinned off on cannot_save target_save
current selfhosted pinned on off cannot_save target_save
current selfhosted pinned on on cannot_save target_save
current selfhosted cleared off off cannot_save target_save
current selfhosted cleared off on cannot_save target_save
current selfhosted cleared on off cannot_save target_save
current selfhosted cleared on on cannot_save target_save
current selfhosted thread off off cannot_save target_save
current selfhosted thread off on cannot_save target_save
current selfhosted thread on off cannot_save target_save
current selfhosted thread on on cannot_save target_save
current selfhosted dm off off cannot_save target_save
current selfhosted dm off on cannot_save target_save
current selfhosted dm on off cannot_save target_save
current selfhosted dm on on cannot_save target_save
retired_same anthropic channel off off listed ran
retired_same anthropic channel off on listed ran
retired_same anthropic channel on off listed ran
retired_same anthropic channel on on listed ran
retired_same anthropic pinned off off breaks backend_unsupported
retired_same anthropic pinned off on breaks backend_unsupported
retired_same anthropic pinned on off breaks sandbox_required
retired_same anthropic pinned on on breaks sandbox_required
retired_same anthropic cleared off off listed ran
retired_same anthropic cleared off on listed ran
retired_same anthropic cleared on off listed ran
retired_same anthropic cleared on on listed ran
retired_same anthropic thread off off unknown ran
retired_same anthropic thread off on unknown ran
retired_same anthropic thread on off unknown ran
retired_same anthropic thread on on unknown ran
retired_same anthropic dm off off unknown ran
retired_same anthropic dm off on unknown ran
retired_same anthropic dm on off unknown ran
retired_same anthropic dm on on unknown ran
retired_same openai channel off off breaks backend_unsupported
retired_same openai channel off on breaks backend_unsupported
retired_same openai channel on off breaks sandbox_required
retired_same openai channel on on unknown ran
retired_same openai pinned off off breaks backend_unsupported
retired_same openai pinned off on breaks backend_unsupported
retired_same openai pinned on off breaks sandbox_required
retired_same openai pinned on on unknown backend_unsupported
retired_same openai cleared off off breaks backend_unsupported
retired_same openai cleared off on breaks backend_unsupported
retired_same openai cleared on off breaks sandbox_required
retired_same openai cleared on on unknown ran
retired_same openai thread off off unknown ran
retired_same openai thread off on unknown ran
retired_same openai thread on off unknown ran
retired_same openai thread on on unknown ran
retired_same openai dm off off cannot_save private_save
retired_same openai dm off on cannot_save private_save
retired_same openai dm on off cannot_save private_save
retired_same openai dm on on cannot_save private_save
retired_same gemini channel off off breaks backend_unsupported
retired_same gemini channel off on breaks backend_unsupported
retired_same gemini channel on off listed ran
retired_same gemini channel on on listed ran
retired_same gemini pinned off off breaks backend_unsupported
retired_same gemini pinned off on breaks backend_unsupported
retired_same gemini pinned on off breaks sandbox_required
retired_same gemini pinned on on breaks sandbox_required
retired_same gemini cleared off off breaks backend_unsupported
retired_same gemini cleared off on breaks backend_unsupported
retired_same gemini cleared on off listed ran
retired_same gemini cleared on on listed ran
retired_same gemini thread off off unknown ran
retired_same gemini thread off on unknown ran
retired_same gemini thread on off unknown ran
retired_same gemini thread on on unknown ran
retired_same gemini dm off off cannot_save private_save
retired_same gemini dm off on cannot_save private_save
retired_same gemini dm on off cannot_save private_save
retired_same gemini dm on on cannot_save private_save
retired_same selfhosted channel off off cannot_save retired_save
retired_same selfhosted channel off on cannot_save retired_save
retired_same selfhosted channel on off cannot_save retired_save
retired_same selfhosted channel on on cannot_save retired_save
retired_same selfhosted pinned off off cannot_save retired_save
retired_same selfhosted pinned off on cannot_save retired_save
retired_same selfhosted pinned on off cannot_save retired_save
retired_same selfhosted pinned on on cannot_save retired_save
retired_same selfhosted cleared off off cannot_save retired_save
retired_same selfhosted cleared off on cannot_save retired_save
retired_same selfhosted cleared on off cannot_save retired_save
retired_same selfhosted cleared on on cannot_save retired_save
retired_same selfhosted thread off off cannot_save retired_save
retired_same selfhosted thread off on cannot_save retired_save
retired_same selfhosted thread on off cannot_save retired_save
retired_same selfhosted thread on on cannot_save retired_save
retired_same selfhosted dm off off cannot_save retired_save
retired_same selfhosted dm off on cannot_save retired_save
retired_same selfhosted dm on off cannot_save retired_save
retired_same selfhosted dm on on cannot_save retired_save
retired_other anthropic channel off off breaks backend_unsupported
retired_other anthropic channel off on breaks backend_unsupported
retired_other anthropic channel on off breaks backend_unsupported
retired_other anthropic channel on on breaks backend_unsupported
retired_other anthropic pinned off off breaks backend_unsupported
retired_other anthropic pinned off on breaks backend_unsupported
retired_other anthropic pinned on off breaks sandbox_required
retired_other anthropic pinned on on breaks sandbox_required
retired_other anthropic cleared off off breaks backend_unsupported
retired_other anthropic cleared off on breaks backend_unsupported
retired_other anthropic cleared on off breaks backend_unsupported
retired_other anthropic cleared on on breaks backend_unsupported
retired_other anthropic thread off off unknown ran
retired_other anthropic thread off on unknown ran
retired_other anthropic thread on off unknown ran
retired_other anthropic thread on on unknown ran
retired_other anthropic dm off off cannot_save private_save
retired_other anthropic dm off on cannot_save private_save
retired_other anthropic dm on off cannot_save private_save
retired_other anthropic dm on on cannot_save private_save
retired_other openai channel off off listed ran
retired_other openai channel off on listed ran
retired_other openai channel on off listed ran
retired_other openai channel on on listed ran
retired_other openai pinned off off breaks backend_unsupported
retired_other openai pinned off on breaks backend_unsupported
retired_other openai pinned on off breaks sandbox_required
retired_other openai pinned on on unknown backend_unsupported
retired_other openai cleared off off listed ran
retired_other openai cleared off on listed ran
retired_other openai cleared on off listed ran
retired_other openai cleared on on listed ran
retired_other openai thread off off unknown ran
retired_other openai thread off on unknown ran
retired_other openai thread on off unknown ran
retired_other openai thread on on unknown ran
retired_other openai dm off off unknown ran
retired_other openai dm off on unknown ran
retired_other openai dm on off unknown private_provider
retired_other openai dm on on unknown private_provider
retired_other gemini channel off off breaks backend_unsupported
retired_other gemini channel off on breaks backend_unsupported
retired_other gemini channel on off listed ran
retired_other gemini channel on on listed ran
retired_other gemini pinned off off breaks backend_unsupported
retired_other gemini pinned off on breaks backend_unsupported
retired_other gemini pinned on off breaks sandbox_required
retired_other gemini pinned on on breaks sandbox_required
retired_other gemini cleared off off breaks backend_unsupported
retired_other gemini cleared off on breaks backend_unsupported
retired_other gemini cleared on off listed ran
retired_other gemini cleared on on listed ran
retired_other gemini thread off off unknown ran
retired_other gemini thread off on unknown ran
retired_other gemini thread on off unknown ran
retired_other gemini thread on on unknown ran
retired_other gemini dm off off cannot_save private_save
retired_other gemini dm off on cannot_save private_save
retired_other gemini dm on off cannot_save private_save
retired_other gemini dm on on cannot_save private_save
retired_other selfhosted channel off off cannot_save target_save
retired_other selfhosted channel off on cannot_save target_save
retired_other selfhosted channel on off cannot_save target_save
retired_other selfhosted channel on on cannot_save target_save
retired_other selfhosted pinned off off cannot_save target_save
retired_other selfhosted pinned off on cannot_save target_save
retired_other selfhosted pinned on off cannot_save target_save
retired_other selfhosted pinned on on cannot_save target_save
retired_other selfhosted cleared off off cannot_save target_save
retired_other selfhosted cleared off on cannot_save target_save
retired_other selfhosted cleared on off cannot_save target_save
retired_other selfhosted cleared on on cannot_save target_save
retired_other selfhosted thread off off cannot_save target_save
retired_other selfhosted thread off on cannot_save target_save
retired_other selfhosted thread on off cannot_save target_save
retired_other selfhosted thread on on cannot_save target_save
retired_other selfhosted dm off off cannot_save private_save
retired_other selfhosted dm off on cannot_save private_save
retired_other selfhosted dm on off cannot_save private_save
retired_other selfhosted dm on on cannot_save private_save
retired_none anthropic channel off off listed ran
retired_none anthropic channel off on listed ran
retired_none anthropic channel on off listed ran
retired_none anthropic channel on on listed ran
retired_none anthropic pinned off off breaks backend_unsupported
retired_none anthropic pinned off on breaks backend_unsupported
retired_none anthropic pinned on off breaks sandbox_required
retired_none anthropic pinned on on breaks sandbox_required
retired_none anthropic cleared off off listed ran
retired_none anthropic cleared off on listed ran
retired_none anthropic cleared on off listed ran
retired_none anthropic cleared on on listed ran
retired_none anthropic thread off off unknown ran
retired_none anthropic thread off on unknown ran
retired_none anthropic thread on off unknown ran
retired_none anthropic thread on on unknown ran
retired_none anthropic dm off off unknown ran
retired_none anthropic dm off on unknown ran
retired_none anthropic dm on off unknown ran
retired_none anthropic dm on on unknown ran
retired_none openai channel off off breaks backend_unsupported
retired_none openai channel off on breaks backend_unsupported
retired_none openai channel on off breaks sandbox_required
retired_none openai channel on on unknown ran
retired_none openai pinned off off breaks backend_unsupported
retired_none openai pinned off on breaks backend_unsupported
retired_none openai pinned on off breaks sandbox_required
retired_none openai pinned on on unknown backend_unsupported
retired_none openai cleared off off breaks backend_unsupported
retired_none openai cleared off on breaks backend_unsupported
retired_none openai cleared on off breaks sandbox_required
retired_none openai cleared on on unknown ran
retired_none openai thread off off unknown ran
retired_none openai thread off on unknown ran
retired_none openai thread on off unknown ran
retired_none openai thread on on unknown ran
retired_none openai dm off off unknown ran
retired_none openai dm off on unknown ran
retired_none openai dm on off unknown private_provider
retired_none openai dm on on unknown private_provider
retired_none gemini channel off off breaks backend_unsupported
retired_none gemini channel off on breaks backend_unsupported
retired_none gemini channel on off listed ran
retired_none gemini channel on on listed ran
retired_none gemini pinned off off breaks backend_unsupported
retired_none gemini pinned off on breaks backend_unsupported
retired_none gemini pinned on off breaks sandbox_required
retired_none gemini pinned on on breaks sandbox_required
retired_none gemini cleared off off breaks backend_unsupported
retired_none gemini cleared off on breaks backend_unsupported
retired_none gemini cleared on off listed ran
retired_none gemini cleared on on listed ran
retired_none gemini thread off off unknown ran
retired_none gemini thread off on unknown ran
retired_none gemini thread on off unknown ran
retired_none gemini thread on on unknown ran
retired_none gemini dm off off unknown ran
retired_none gemini dm off on unknown ran
retired_none gemini dm on off unknown private_provider
retired_none gemini dm on on unknown private_provider
retired_none selfhosted channel off off cannot_save target_save
retired_none selfhosted channel off on cannot_save target_save
retired_none selfhosted channel on off cannot_save target_save
retired_none selfhosted channel on on cannot_save target_save
retired_none selfhosted pinned off off cannot_save target_save
retired_none selfhosted pinned off on cannot_save target_save
retired_none selfhosted pinned on off cannot_save target_save
retired_none selfhosted pinned on on cannot_save target_save
retired_none selfhosted cleared off off cannot_save target_save
retired_none selfhosted cleared off on cannot_save target_save
retired_none selfhosted cleared on off cannot_save target_save
retired_none selfhosted cleared on on cannot_save target_save
retired_none selfhosted thread off off cannot_save target_save
retired_none selfhosted thread off on cannot_save target_save
retired_none selfhosted thread on off cannot_save target_save
retired_none selfhosted thread on on cannot_save target_save
retired_none selfhosted dm off off cannot_save target_save
retired_none selfhosted dm off on cannot_save target_save
retired_none selfhosted dm on off cannot_save target_save
retired_none selfhosted dm on on cannot_save target_save
"""


def _job_fire_cases():
    cases: dict[tuple[str, str, str, bool, bool], tuple[str, str]] = {}
    for line in _JOB_FIRE_EXPECTATIONS.splitlines():
        agent_id, target, destination, place_choice, opt_in, verdict, fire = line.split()
        key = (agent_id, target, destination, place_choice == "on", opt_in == "on")
        assert key not in cases, line
        cases[key] = (verdict, fire)
    grid = tuple(
        itertools.product(
            ("current", "retired_same", "retired_other", "retired_none"),
            ("anthropic", "openai", "gemini", "selfhosted"),
            ("channel", "pinned", "cleared", "thread", "dm"),
            (False, True),
            (False, True),
        )
    )
    assert cases.keys() == set(grid)
    return tuple(
        pytest.param(
            *key, *cases[key], id=f"{key[0]}-{key[1]}-{key[2]}-place-{key[3]}-opt-{key[4]}"
        )
        for key in grid
    )


JOB_FIRE_STATES = _job_fire_cases()


@pytest.mark.parametrize(
    "agent_id_state,target,destination,channel_choices,opt_in,expected_verdict,expected_fire",
    JOB_FIRE_STATES,
)
async def test_a_saved_job_check_matches_its_scheduler_fire(
    fresh_tenant: tuple[ProviderPreparationRequest, object, FakeEnvironments],
    switched_request: tuple[object, ...],
    monkeypatch: pytest.MonkeyPatch,
    agent_id_state: str,
    target: Provider,
    destination: str,
    channel_choices: bool,
    opt_in: bool,
    expected_verdict: str,
    expected_fire: str,
    record_property: Callable[[str, object], None],
    tmp_path: Path,
) -> None:
    from decimal import Decimal

    from daimon.adapters.scheduler.main import _build_fire  # pyright: ignore[reportPrivateUsage]
    from daimon.core import output_delivery
    from daimon.core.authz import Subject
    from daimon.core.backend_check import CheckContext, CheckIdentity, check_backend
    from daimon.core.channel_backend import (
        AgentBackendRefused,
        AgentBackendService,
        BackendActor,
        clear_channel_backend,
        current_backend,
        kept_thread_backend,
        load_backend_agent,
        set_channel_backend,
    )
    from daimon.core.errors import StoreError
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.ma_resolver import new_resolver_cache
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.scheduler import run_one_tick
    from daimon.core.scope import DeploymentDefault
    from daimon.core.stores import mux_state
    from daimon.core.stores.agent_backends import current
    from daimon.core.stores.backend_check import has_thread_kept_state
    from daimon.core.stores.direct_messages import set_dm_agent_name, set_dm_enabled
    from daimon.core.stores.domain import BackendAgent, FeatureTarget, SandboxPin, pin_json
    from daimon.core.stores.feature_values import get_feature_value, set_feature_value
    from daimon.core.stores.identity import (
        find_platform_principal,
        get_or_create_platform_principal,
    )
    from daimon.core.stores.routines import create_routine, get_routine
    from daimon.core.stores.tenants import get_tenant
    from daimon.testing.factories import make_ledger_entry, make_tenant_config
    from daimon.testing.settings_mock import bare_settings
    from mux.contracts.config import BackendConfig
    from mux.contracts.ids import ChannelRef, ThreadRef
    from mux.contracts.resources import ProviderBinding
    from mux.profiles import MANAGED_AGENTS

    request, _, _ = fresh_tenant
    router = switched_request[5]
    assert isinstance(router, MARouter)
    sessions = request.deps.sessionmaker

    async def member(_tenant: UUID, _guild: str, _user: str) -> Membership:
        return Membership(is_member=True)

    members = CachedMembershipResolver(member)
    if target == "gemini":
        import httpx
        from google import genai
        from mux.drivers.gemini.deployment import GeminiClients
        from mux.testing.drivers.gemini.catalog_wire import Wire as GeminiCatalogWire
        from mux.testing.isolated_sdk import build_gemini_client

        from .test_gemini_codec import interaction

        catalog = GeminiCatalogWire()

        def gemini_reply(native_request: httpx.Request) -> httpx.Response:
            path = native_request.url.path
            if "/agents" in path:
                return catalog.handle(native_request)
            if native_request.method == "POST" and path.endswith("/interactions"):
                return httpx.Response(200, json=interaction("grid-interaction"))
            if native_request.method == "GET" and path.endswith("/interactions/grid-interaction"):
                return httpx.Response(200, json=interaction("grid-interaction"))
            if native_request.method == "GET" and "/environments/" in path and "/files" in path:
                return httpx.Response(200, json={"files": []})
            return httpx.Response(404, json={"error": {"message": "not found"}})

        gemini_sdk = build_gemini_client(transport=httpx.MockTransport(gemini_reply))

        class GeminiClientsForTest(GeminiClients):
            def get(self, api_key: str) -> genai.Client:
                return gemini_sdk

            async def aclose(self) -> None:
                await gemini_sdk.aio.aclose()
                gemini_sdk.close()

        request.deps.provider_clients._gemini = GeminiClientsForTest()  # pyright: ignore[reportPrivateUsage]
    source = request.admission.agent
    record_property(
        "saved_state",
        f"{agent_id_state}/{target}/{destination}/{channel_choices}/{opt_in}",
    )
    old_id = agent_id_state != "current"
    retired_backend = (
        target
        if agent_id_state == "retired_same"
        else ("openai" if target != "openai" else "anthropic")
        if agent_id_state == "retired_other"
        else None
    )
    router.add_agent_list(source)
    router.add_agent(source)
    if target == "anthropic" or retired_backend == "anthropic" or destination in ("thread", "dm"):
        import httpx
        from mux.testing.drivers.anthropic.ma import sse_response
        from mux.testing.drivers.anthropic.ma_models import ma_session

        session_body = ma_session(agent=source, environment_id=request.admission.environment.id)

        def create_managed_session(incoming: httpx.Request, _match: object) -> httpx.Response:
            nonlocal session_body
            metadata = {
                str(key): str(value)
                for key, value in json.loads(incoming.content).get("metadata", {}).items()
            }
            session_body = ma_session(
                agent=source,
                environment_id=request.admission.environment.id,
                metadata=metadata,
            )
            return httpx.Response(200, json=session_body.model_dump(mode="json"))

        router.add("POST", r"/v1/sessions", create_managed_session)
        router.add(
            "GET",
            r"/v1/sessions/[^/]+",
            lambda _request, _match: httpx.Response(200, json=session_body.model_dump(mode="json")),
        )
        router.add(
            "POST",
            r"/v1/sessions/[^/]+/events",
            lambda _request, _match: httpx.Response(200, json={}),
        )
        router.add(
            "GET",
            r"/v1/sessions/[^/]+/events/stream",
            lambda _request, _match: sse_response(
                [
                    {
                        "id": "evt_1",
                        "type": "agent.message",
                        "processed_at": datetime.now(UTC).isoformat(),
                        "content": [{"type": "text", "text": "ok"}],
                    },
                    {
                        "id": "evt_2",
                        "type": "session.status_idle",
                        "processed_at": datetime.now(UTC).isoformat(),
                        "stop_reason": {"type": "end_turn"},
                    },
                ]
            ),
        )
        router.add(
            "GET", r"/v1/files", lambda _request, _match: httpx.Response(200, json={"data": []})
        )
    if old_id:
        import httpx

        router.add(
            "GET",
            r"/v1/agents/retired-agent",
            lambda _request, _match: httpx.Response(404, json={"error": {"message": "not found"}}),
        )
    router.add_environment_list(request.admission.environment)
    tenant_id = request.tenant_id
    starting_revision = request.admission.backend_revision
    assert starting_revision is not None
    channel_id = starting_revision.channel.channel_id
    owner_id = "999" if destination == "dm" else request.external_user_id
    agent_name = request.admission.config.agent_name
    assert agent_name is not None
    settings = bare_settings()
    settings = settings.model_copy(
        update={
            "turn": settings.turn.model_copy(
                update={"channel_backends": channel_choices, "agent_backends": True}
            )
        }
    )
    loaded_agent = await load_backend_agent(
        request.deps.anthropic,
        sessions,
        tenant_id=tenant_id,
        agent_name=agent_name,
        actual_agent=source,
    )
    async with sessions() as session:
        original = await current(
            session, tenant_id, derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=source.id)
        )
        assert original is not None
    service = AgentBackendService(sessions, enabled=True)
    actor = BackendActor(tenant_id, request.admission.account_id, Subject(is_admin=True))
    if retired_backend is not None:
        retired = BackendAgent(
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="retired-agent"),
            name=agent_name,
            configuration_digest="retired",
        )
        try:
            await service.set_backend(retired, retired_backend, 0, actor)
        except AgentBackendRefused as refused:
            assert (expected_verdict, expected_fire) == ("cannot_save", "retired_save")
            assert retired_backend == "selfhosted" and refused.reason == "model_not_selectable"
            record_property("cannot_be_saved_by", "AgentBackendService.set_backend")
            return
        async with sessions() as session:
            stored_retired = await current(session, tenant_id, retired.agent_id)
            assert stored_retired is not None and stored_retired.backend == retired_backend
    before = await service.set_backend(loaded_agent, "anthropic", original.local, actor)
    assert settings.turn.channel_backends is channel_choices
    async with sessions.begin() as session:
        tenant = await get_tenant(session, tenant_id)
        assert tenant is not None
        await make_tenant_config(
            session,
            tenant=tenant,
            agent_name=agent_name,
            environment_name=request.admission.config.environment_name,
        )
        await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("10"))
        principal = None
        if destination != "dm":
            principal = await get_or_create_platform_principal(
                session,
                tenant_id=tenant_id,
                platform=tenant.platform,
                external_id=request.external_user_id,
            )
        if destination == "dm":
            await set_dm_enabled(session, tenant_id=tenant_id, enabled=True)
            await set_dm_agent_name(session, tenant_id=tenant_id, agent_name=agent_name)
        try:
            job = await create_routine(
                session,
                tenant_id=tenant_id,
                created_by_user_id=owner_id,
                agent_id="retired-agent" if old_id else source.id,
                agent_name=agent_name,
                cron_expr="0 9 * * *",
                timezone_="UTC",
                trigger_message="report",
                destination_kind=(
                    "thread"
                    if destination == "thread"
                    else "dm"
                    if destination == "dm"
                    else "channel"
                ),
                destination_id=(
                    "kept-thread"
                    if destination == "thread"
                    else "999"
                    if destination == "dm"
                    else channel_id
                ),
                channel_id=channel_id,
                next_fire_at=datetime.now(UTC) - timedelta(seconds=1),
                private=destination == "dm",
            )
        except StoreError as refused:
            assert (expected_verdict, expected_fire) == ("cannot_save", "private_save")
            assert destination == "dm" and "private job" in str(refused).lower()
            record_property("cannot_be_saved_by", "create_routine")
            return
        if opt_in:
            await set_feature_value(
                session,
                tenant_id=tenant_id,
                target=FeatureTarget("routine", routine_id=job.id),
                key="routine_sandbox_tools",
                value="on",
                set_by=None,
                surface="cli",
                pin=pin_json(
                    SandboxPin(
                        source.id,
                        source.version,
                        request.admission.environment.id,
                        datetime.fromisoformat(
                            str(request.admission.environment.updated_at).replace("Z", "+00:00")
                        ),
                        provider=target,
                    )
                ),
            )
        if destination == "thread":
            assert principal is not None
            await mux_state.put_binding(
                session,
                ProviderBinding(
                    id=f"binding-{tenant_id}",
                    thread=ThreadRef(
                        channel=ChannelRef(
                            tenant_id=str(tenant_id),
                            platform=tenant.platform,
                            channel_id=channel_id,
                        ),
                        thread_id="kept-thread",
                    ),
                    provider="anthropic",
                    profile=MANAGED_AGENTS.profile_id,
                    native_refs={"session": f"kept-session-{tenant_id}"},
                    generation=1,
                    config_revision=0,
                    legacy_account_id=str(principal.account_id),
                ),
                expected_generation=0,
            )
        if destination in ("pinned", "cleared"):
            place = ChannelRef(
                tenant_id=str(tenant_id), platform=tenant.platform, channel_id=channel_id
            )
            await set_channel_backend(
                session,
                place,
                BackendConfig(
                    backend="openai", profile="openai.persistent_workspace", model="gpt-6-luna"
                ),
            )
            if destination == "cleared":
                await clear_channel_backend(session, place)
    async with sessions() as session:
        stored_job = await get_routine(session, job.id, tenant_id=tenant_id)
        assert stored_job is not None
        assert stored_job.agent_id == ("retired-agent" if old_id else source.id)
        assert stored_job.agent_name == agent_name
        assert stored_job.private is (destination == "dm")
        assert stored_job.created_by_user_id == owner_id
        assert stored_job.channel_id == channel_id
        assert stored_job.source_provenance_known
        assert stored_job.destination_kind == destination.replace("pinned", "channel").replace(
            "cleared", "channel"
        )
        assert stored_job.destination_id == (
            "kept-thread"
            if destination == "thread"
            else "999"
            if destination == "dm"
            else channel_id
        )
        stored_source = await current(session, tenant_id, loaded_agent.agent_id)
        assert stored_source is not None and stored_source == before
        assert stored_source.backend == "anthropic"
        if agent_id_state == "retired_none":
            assert (
                await current(
                    session,
                    tenant_id,
                    derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="retired-agent"),
                )
            ) is None
        stored_owner = await find_platform_principal(
            session,
            tenant_id=tenant_id,
            platform=tenant.platform,
            external_id=owner_id,
        )
        assert (stored_owner is None) is (destination == "dm")
        stored_opt_in = await get_feature_value(
            session,
            tenant_id=tenant_id,
            target=FeatureTarget("routine", routine_id=job.id),
            key="routine_sandbox_tools",
        )
        if opt_in:
            assert stored_opt_in is not None and stored_opt_in.value == "on"
            assert stored_opt_in.pin is not None
            assert stored_opt_in.pin["agent_id"] == source.id
            assert stored_opt_in.pin.get("provider", "anthropic") == target
        else:
            assert stored_opt_in is None
        if destination == "thread":
            assert await has_thread_kept_state(
                session,
                tenant_id=tenant_id,
                platform=tenant.platform,
                thread_id="kept-thread",
            )
            assert (
                await kept_thread_backend(
                    session,
                    tenant_id=tenant_id,
                    platform=tenant.platform,
                    channel_id=channel_id,
                    thread_id="kept-thread",
                    caller_id=stored_job.created_by_user_id,
                )
                == "anthropic"
            )
        place = ChannelRef(
            tenant_id=str(tenant_id), platform=tenant.platform, channel_id=channel_id
        )
        saved_pin = await current_backend(session, place)
        if destination in ("pinned", "cleared"):
            assert saved_pin is not None and saved_pin.backend == (
                "anthropic" if destination == "cleared" else "openai"
            )
            assert (await mux_state.config_origin(session, saved_pin.channel, saved_pin.local)) == (
                "channel_clear" if destination == "cleared" else "channel"
            )
            if destination == "pinned":
                # This workload has a saved pin and an agent template, but no fixed
                # deployment for the channel. The real fire can refuse after preflight.
                (tmp_path / "runtime.json").write_text(
                    json.dumps(
                        [
                            {
                                "profile": "openai.persistent_workspace",
                                "tenant_id": str(tenant_id),
                                "platform": tenant.platform,
                                "channel_id": channel_id,
                                "account_id": "*",
                                "config_digest": saved_pin.digest,
                                "project": "proj_test",
                                "environment_id": "native-template",
                                "api_key_env": "DAIMON_CHANNEL_OPENAI_KEY",
                                "root_materialization": True,
                                "spend_limit_usd_cents": 50,
                            }
                        ]
                    )
                )
        else:
            assert saved_pin is None
    async with sessions() as session:
        try:
            proposed = await service.plan_revision(
                session, loaded_agent, target, before.local, "set"
            )
        except AgentBackendRefused as refused:
            assert (expected_verdict, expected_fire) == ("cannot_save", "target_save")
            assert target == "selfhosted" and refused.reason == "model_not_selectable"
            with pytest.raises(AgentBackendRefused) as writer_refused:
                await service.set_backend(loaded_agent, target, before.local, actor)
            assert writer_refused.value.reason == refused.reason
            record_property("cannot_be_saved_by", "AgentBackendService.set_backend")
            return
        assert expected_verdict != "cannot_save"
        assert proposed.backend == target
        items = await check_backend(
            session,
            CheckContext(
                platform=request.platform,
                identity=CheckIdentity.of(
                    tenant_id,
                    routing_name=agent_name,
                    agent_id=source.id,
                    names=(agent_name,),
                ),
                current=before,
                planned=proposed,
                settings=settings,
                anthropic=request.deps.anthropic,
                sessionmaker=sessions,
                loaded_agent=loaded_agent,
            ),
            tenant_id=tenant_id,
            target=target,
        )
    shown = next(item for item in items if item.section == "jobs" and item.ref == str(job.id))
    saved = await service.set_backend(loaded_agent, target, before.local, actor)
    assert saved.backend == target
    async with sessions() as session:
        stored_target = await current(session, tenant_id, loaded_agent.agent_id)
        assert stored_target is not None and stored_target == saved
        assert stored_target.agent_name == agent_name
    named_agent = await load_backend_agent(
        request.deps.anthropic,
        sessions,
        tenant_id=tenant_id,
        agent_name=agent_name,
    )
    assert named_agent.agent_id == loaded_agent.agent_id
    fire = await _build_fire(
        client=request.deps.anthropic,
        sm=sessions,
        settings=settings,
        deployment_default=DeploymentDefault(
            agent_name=agent_name,
            environment_name=request.admission.config.environment_name,
        ),
        resolver_cache=new_resolver_cache(),
        membership_resolver=members,
        dm_turn_deps=replace(
            request.deps,
            settings=settings,
            membership_resolver=members,
            channel_backends=channel_choices,
            agent_backends=True,
        ),
    )
    with monkeypatch.context() as during_fire:
        # Skip the file settlement wait only while running this scheduler tick.
        during_fire.setattr(output_delivery, "_POLL_DELAYS_S", (0.0, 0.0, 0.0))
        during_fire.setattr(output_delivery, "_MIN_SETTLE_S", 0.0)
        await run_one_tick(
            now=datetime.now(UTC),
            sm=sessions,
            fire=fire,
            max_age=timedelta(minutes=5),
            max_concurrent_fires=2,
            dispatch_timeout_s=30,
            wait_for_completion=True,
        )
    async with sessions() as session:
        fired = await get_routine(session, job.id, tenant_id=tenant_id)
    assert fired is not None
    assert fired.last_fired_at is not None
    record_property("job_verdict", shown.verdict)
    assert shown.verdict == expected_verdict, shown
    if destination == "thread":
        count = next(item for item in items if item.kind == "kept_state_count")
        assert count.verdict == "unknown"
        assert "1 job has" in count.reason
    if expected_verdict == "unknown":
        if destination == "thread":
            assert "saved conversation information" in shown.reason
        elif destination == "dm":
            assert "The owner has no saved account here." in shown.reason
        else:
            assert opt_in and "could not be confirmed" in shown.reason
    elif expected_verdict == "breaks":
        if expected_fire == "sandbox_required":
            assert "tools turned on" in shown.reason.lower()
        else:
            assert "backend_unsupported" in shown.reason
    if expected_fire == "ran":
        assert fired.last_error is None
        assert fired.last_result_tail is not None
    else:
        assert fired.last_result_tail is None
        expected_error = {
            "backend_unsupported": "backend_unsupported",
            "sandbox_required": (
                "This routine's agent is on OpenAI, which always runs it with a shell. "
                "Ask a server admin to turn on sandbox tools for this routine."
            ),
            "private_provider": "A private job needs an agent on Claude; this agent runs elsewhere.",
        }
        assert fired.last_error == expected_error[expected_fire]


async def test_an_open_gpt_thread_continues_in_a_fresh_session_once_the_project_is_named(
    fresh_tenant,
):
    """A thread bound under the fixed label is not refused once the deployment names its
    OpenAI project: its next turn runs in a replacement session there, and every call
    from then on names that project."""
    request, wire, environments = fresh_tenant
    await _gpt_turn(request, 0)
    before = len(wire.requests)
    named = replace(request, deps=replace(request.deps, openai_project="proj_new"))

    moved = await _gpt_turn(named, 1)

    assert (moved.continuity.state, moved.continuity.transfer_kind) == (
        "replaced_after_loss",
        "history",
    ), (
        "the thread continues in a replacement session; the old project's session can't be "
        "read from the new one, so the thread's own messages carry over"
    )
    assert moved.session_ref.account_scope_id == "proj_new", "the new session is in the project"
    assert len(wire.posts) == 2, "a second session was created for the thread"
    assert environments.creates == 2 and environments.projects[-1] == "proj_new", (
        "the tenant's environment was made again in the named project"
    )
    headers = [r.headers.get("OpenAI-Project") for r in wire.requests]
    assert set(headers[:before]) == {None}, "before the switch no call named a project"
    assert set(headers[before:]) == {"proj_new"}, "after it, every call names the project"


async def test_an_unknown_deployment_creates_nothing(provisioning, monkeypatch):
    request, environments, _ = provisioning
    monkeypatch.setattr(openai_deployment, "_deployment_id", AsyncMock(return_value=None))
    assert await openai_deployment.prepare_tenant_environment(request) is request
    assert environments.creates == 0


def test_a_name_needs_a_deployment():
    with pytest.raises(ValueError):
        environment_name("", TENANT)


@pytest.mark.parametrize(
    ("status", "body", "expected"),
    [
        (200, "example-staging\n", "example-staging"),
        (404, "example-staging", None),
        (200, "", None),
        (200, "Not A Project!", None),
    ],
)
async def test_the_deployment_is_this_hosts_gcp_project(monkeypatch, status, body, expected):
    import httpx

    monkeypatch.setattr(openai_environment, "_deployment", None)
    monkeypatch.setattr(openai_environment, "_missed_until", None)
    seen: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(status, text=body)

    found = await openai_environment.deployment_id(transport=httpx.MockTransport(answer))
    assert found == expected
    assert seen[0].url == openai_environment.METADATA_PROJECT_URL
    assert seen[0].headers["Metadata-Flavor"] == "Google"
    # Kept once read; a miss is remembered briefly, so the next turn doesn't ask again.
    assert openai_environment._deployment == expected
    again = await openai_environment.deployment_id(transport=httpx.MockTransport(answer))
    assert again == expected and len(seen) == 1


async def test_off_gcp_the_deployment_is_unknown(monkeypatch):
    import httpx

    monkeypatch.setattr(openai_environment, "_deployment", None)
    monkeypatch.setattr(openai_environment, "_missed_until", None)

    def unreachable(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("no metadata server", request=request)

    assert (
        await openai_environment.deployment_id(transport=httpx.MockTransport(unreachable)) is None
    )


async def test_off_gcp_the_stored_id_names_the_deployment(monkeypatch, db_session_factory):
    import httpx

    monkeypatch.setattr(openai_environment, "_deployment", None)
    monkeypatch.setattr(openai_environment, "_missed_until", None)

    def unreachable(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("no metadata server", request=request)

    transport = httpx.MockTransport(unreachable)
    plain = await openai_environment.deployment_id(
        transport=transport, sessionmaker=db_session_factory
    )
    labelled = await openai_environment.deployment_id(
        transport=transport, sessionmaker=db_session_factory, project="proj_a"
    )
    again = await openai_environment.deployment_id(
        transport=transport, sessionmaker=db_session_factory
    )

    assert plain is not None and len(plain) == 12, "the stamped id stands in off GCP"
    assert again == plain, "the stamp is read back, never re-minted"
    assert labelled == f"{plain}-proj_a", "another OpenAI project names differently"
    assert openai_environment._deployment is None, "a stored id is never kept as a GCP project"


async def test_a_miss_is_asked_again_after_it_expires(monkeypatch):
    import httpx

    monkeypatch.setattr(openai_environment, "_deployment", None)
    monkeypatch.setattr(
        openai_environment, "_missed_until", datetime.now(UTC) - timedelta(seconds=1)
    )
    answered = httpx.MockTransport(lambda request: httpx.Response(200, text="example-prod"))
    assert await openai_environment.deployment_id(transport=answered) == "example-prod"


@pytest.mark.parametrize("late", ["fails", "succeeds"])
async def test_a_stalled_create_that_was_superseded_never_overwrites_it(late):
    gate = asyncio.Event()
    store, clock = MemoryStateStore(), Clock()
    stalled = FakeEnvironments(gate=gate, fail=1 if late == "fails" else 0)
    first = asyncio.create_task(_get(store, stalled, clock))
    await asyncio.sleep(0)
    # The first create hangs past STALE_AFTER: another turn reconciles (absent) and creates.
    clock.at += STALE_AFTER
    other = FakeEnvironments()
    winner = await _get(store, other, clock)
    gate.set()
    if late == "fails":
        with pytest.raises(AdmissionDenied) as refused:
            await first
        assert refused.value.reason == "provider_setup_pending"
    else:
        assert await first == winner  # the recorded id, not its own late one
    record = await store.get_operation(
        openai_environment.operation_scope(TENANT), operation_key(PROJECT)
    )
    assert record is not None and record.operation.status == "processed"
    assert await _get(store, other, clock) == winner
