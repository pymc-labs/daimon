"""A turn held, shared or sealed while a hosted provider prepares it waits; the next one is held.

Preparation decides the admission again, makes the runtime that signs the turn's MCP credential
from that answer, and asks again later. A change before the first answer applies to the turn; one
after it makes the turn wait. Each test drives the production path: `admit`, `bind_session`,
`run_prepared_turn`, the real Daimon MCP server, and a fake provider that reads the credential of
the request it gets.
"""

from __future__ import annotations

import io
import json
import os
import uuid
import zipfile
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import ModuleType, SimpleNamespace
from typing import Any

import httpx
import jwt
import pytest
from anthropic.types.beta import BetaLimitedNetwork, BetaManagedAgentsCustomSkill
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core._models import (
    Account,
    MuxOperation,
    PlatformPrincipal,
    ProviderBindingSlot,
    Tenant,
    ThreadLease,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.channel_backend import AgentBackendService, BackendActor, BackendAgent
from daimon.core.config import McpSettings
from daimon.core.defaults.owned import create_owned_record, owned_scope
from daimon.core.execution_grant import WorkflowExecution, current_execution
from daimon.core.mcp_hold import HOLD_CLAIM
from daimon.core.provider_routine import admit_provider_routine
from daimon.core.rule_views import routine_origin
from daimon.core.selfhosted_models import catalog_row
from daimon.core.session_seal import SEAL_CLAIM
from daimon.core.stores import mux_state, selfhosted_catalog
from daimon.core.stores.access_policy import load_access_policy, set_access_policy
from daimon.core.stores.domain import SelfHostedSetupRow
from daimon.core.stores.identity import find_platform_principal, mark_principal_foreign
from daimon.core.stores.selfhosted_resources import SelfHostedAgents, SelfHostedEnvironments
from daimon.core.stores.shared_channels import mark_channel_shared
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn import gemini_prepare, openai_host, replace_binding, selfhosted_host
from daimon.core.turn.admission import Admission, admit, counterpart_pin
from daimon.core.turn.errors import AdmissionDenied, SessionBusyError
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn.prepare import PreparedTurn, bind_session
from daimon.core.turn.runtimes import build_channel_runtime
from daimon.core.turn_hold import RequesterOrg
from daimon.core.turn_origin import origin_stamp
from daimon.testing.asgi import mcp_session
from daimon.testing.factories import (
    make_account,
    make_ledger_entry,
    make_platform_principal,
    make_tenant,
    make_tenant_config,
)
from daimon.testing.ma_models import ma_environment
from daimon.testing.settings_mock import bare_settings
from daimon.testing.turn_fakes import run_prepared
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec, EnvironmentSpec
from mux.drivers.selfhosted.wire import ModelEntry
from mux.state.lease import StaleFence
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from mux.testing.drivers.anthropic.ma_models import EMPTY_CLOUD_CONFIG
from pydantic import SecretStr
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from .conformance_support import ACCOUNT, TENANT
from .test_declared_drop_preparation import switched_request as switched_request
from .test_gemini_full_source import PARAMS as GEMINI
from .test_gemini_template_mcp import template as gemini_template  # noqa: F401
from .test_openai_full_source import PARAMS as OPENAI
from .test_openai_template_mcp import bearer, serve_skill
from .test_openai_template_mcp import template as openai_template  # noqa: F401
from .test_provider_dispatch import SCOPE
from .test_selfhosted_host import (
    REVISION,
    _records_only_anthropic,
    composed,  # noqa: F401
    pinned_leg,  # noqa: F401
)

ROOM = "channel"
#: What a provider makes for a conversation, as its request paths name it.
MAKES = ("/environments", "/files", "/sessions", "/interactions", "/turns")
#: A new conversation for each change, one the change reaches in the middle, and a change that
#: lands right after admission.
CASES = [
    ("shared", "new"),
    ("sealed", "new"),
    ("foreign", "new"),
    ("shared", "continued"),
    ("shared", "admitted"),
    ("sealed", "admitted"),
]


@pytest.fixture(name="owned")
async def slack_owned(db_preflight, db_committing_engine, provider_keys):
    """`test_agent_backend.owned` in a Slack workspace, the platform these turns run on."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="slack")
        account = await make_account(session, tenant=tenant)
    agent = BackendAgent(
        tenant_id=tenant.id, agent_id=uuid.uuid4(), name="helper", configuration_digest="actual"
    )
    actor = BackendActor(tenant.id, account.id, Subject(is_admin=True))
    return AgentBackendService(sessions, enabled=True), agent, actor, sessions


def _settings(mcp: McpSettings) -> Any:
    return bare_settings().model_copy(update={"mcp": mcp, "features": {"host_call_gate": "on"}})


def _mcp_server(request: Any) -> Any:
    return create_mcp_app(
        settings=_settings(request.deps.mcp),
        sessionmaker=request.deps.sessionmaker,
        anthropic=request.deps.anthropic,
    )


@pytest.fixture
async def source_mcp(switched_request):
    return _mcp_server(switched_request[0])


@dataclass
class _Rig:
    """One person's turns in one room, on one provider."""

    request: Any
    module: ModuleType
    app: Any
    tied: bool = False
    #: The credential's claims, and whether a general workspace read got through, per message.
    sent: list[tuple[dict[str, Any], str]] = field(default_factory=list)
    #: The requests that made something at the provider.
    made: list[str] = field(default_factory=list)

    def asked(self, call: httpx.Request) -> None:
        if call.method == "POST" and any(name in call.url.path for name in MAKES):
            self.made.append(call.url.path)

    async def kept(self) -> tuple[list[str], list[Any]]:
        """What the provider made, and the sessions conversations are bound to."""
        bound = select(ProviderBindingSlot.binding_id, ProviderBindingSlot.generation)
        async with self.request.deps.sessionmaker() as db:
            return [*self.made], sorted((await db.execute(bound)).tuples())

    async def arrived(self, token: str | None) -> None:
        """The provider got a message: read and use its credential while it is live."""
        assert token is not None, "every one of these turns carries Daimon's MCP"
        answer = await mcp_session(
            self.app,
            token=token,
            method="tools/call",
            params={"name": "call_tool", "arguments": {"name": "list_routines", "arguments": {}}},
        )
        refused = "limited to its own channel" in json.dumps(answer)
        allowed = not answer["result"].get("isError", False)
        answered = "allowed" if allowed else "held" if refused else "failed"
        self.sent.append((jwt.decode(token, options={"verify_signature": False}), answered))

    async def policy(self, *sealed: str) -> None:
        name = self.request.admission.config.agent_name
        policy = TenantAccessPolicy(
            agent_channel_pins={name: (ROOM,)} if self.tied else {},
            sealed_channel_ids=sealed,
        )
        async with self.request.deps.sessionmaker.begin() as db:
            await set_access_policy(db, tenant_id=self.request.tenant_id, policy=policy)

    async def change(self, what: str) -> None:
        request = self.request
        where = {"tenant_id": request.tenant_id, "platform": request.platform}
        if what == "sealed":
            return await self.policy(ROOM)
        if what == "thread sealed":
            return await self.policy(f"{ROOM}:{request.thread_id}")
        async with request.deps.sessionmaker.begin() as db:
            if what == "shared":
                await mark_channel_shared(db, **where, channel_id=ROOM, source="platform")
                return
            person = await find_platform_principal(
                db, **where, external_id=request.external_user_id
            )
            assert person is not None
            await mark_principal_foreign(db, principal_id=person.id, home_id="T_ELSEWHERE")

    async def admitted(self) -> Admission:
        request = self.request
        return await admit(
            request.deps,
            tenant_id=request.tenant_id,
            platform=request.platform,
            external_user_id=request.external_user_id,
            channel_id=ROOM,
            thread_id=request.thread_id,
            now=datetime.now(UTC),
            requester_org=RequesterOrg.HOST,
            event_role_ids=None,
            origin="chat",
        )

    async def routine(self) -> Admission:
        """A fire of the person's routine into this thread, as the scheduler places it now."""
        request = self.request
        row = SimpleNamespace(
            id=uuid.uuid4(),
            tenant_id=request.tenant_id,
            created_by_user_id=request.external_user_id,
            agent_id=str(request.admission.agent.id),
            agent_name=request.admission.config.agent_name,
            destination_kind="thread",
            destination_id=f"{ROOM}:{request.thread_id}",
            channel_id=ROOM,
        )
        async with request.deps.sessionmaker() as db:
            policy = await load_access_policy(db, tenant_id=request.tenant_id)
        return await admit_provider_routine(
            request.deps,
            row,
            platform=request.platform,
            owner=request.external_user_id,
            subject=Subject(platform_user_id=request.external_user_id),
            sandbox=None,
            hold=None,
            origin_place=routine_origin(policy, row, platform=request.platform),
        )

    async def prepare(self, *, admitted_before: str | None = None) -> PreparedTurn:
        admission = await self.admitted()
        if admitted_before is not None:
            await self.change(admitted_before)
        return await self.bind(admission)

    async def bind(self, admission: Admission, *, reuse_existing: bool = True) -> PreparedTurn:
        request = self.request
        return await bind_session(
            request.deps,
            admission,
            tenant_id=request.tenant_id,
            platform=request.platform,
            external_user_id=request.external_user_id,
            thread_id=request.thread_id,
            session_account_id=request.session_account_id,
            reuse_existing=reuse_existing,
        )

    async def turn(self, *, admitted_before: str | None = None) -> PreparedTurn:
        prepared = await self.prepare(admitted_before=admitted_before)
        await self.run(prepared)
        return prepared

    async def run(self, prepared: PreparedTurn) -> None:
        outcome = await run_prepared(
            self.request.deps,
            prepared,
            tenant_id=self.request.tenant_id,
            platform=self.request.platform,
            thread_id=self.request.thread_id,
            external_user_id=self.request.external_user_id,
            operation_key=str(uuid.uuid4()),
        )
        assert outcome.state.error is None
        await drain_outcomes()

    async def told_to_wait(self, monkeypatch: pytest.MonkeyPatch, what: str, *, call: int) -> None:
        """`what` lands right before preparation's `call`-th re-check: the turn leaves nothing."""
        real, calls = self.module.reauthorize, []
        kept: list[Any] = []

        async def changed_first(deps: Any, admission: Admission) -> Admission:
            calls.append(admission)
            if len(calls) == call:
                await self.change(what)
                kept.append(await self.kept())
            return await real(deps, admission)

        before = len(self.sent)
        with monkeypatch.context() as patched:
            patched.setattr(self.module, "reauthorize", changed_first)
            with pytest.raises(SessionBusyError) as waits:
                await self.prepare()
        assert waits.value.pending_reasons == ("seal",)
        assert len(self.sent) == before, "nothing was sent to the provider"
        assert kept == [await self.kept()], "no environment, file, session or replacement after it"
        assert len(calls) == call


async def _started(request: Any, module: ModuleType, app: Any, *, tied: bool = False) -> _Rig:
    async with request.deps.sessionmaker.begin() as db:
        tenant = await db.get(Tenant, request.tenant_id)
        account = await db.get(Account, request.admission.account_id)
        assert tenant is not None and account is not None
        await make_ledger_entry(db, tenant=tenant, delta_usd=Decimal("10"))
        of_account = PlatformPrincipal.account_id == account.id
        if await db.scalar(select(PlatformPrincipal).where(of_account)) is None:
            await make_platform_principal(
                db,
                platform=request.platform,
                external_id=request.external_user_id,
                tenant=tenant,
                account=account,
            )
    deps = replace(request.deps, settings=_settings(request.deps.mcp))
    rig = _Rig(replace(request, deps=deps), module, app, tied)
    await rig.policy()
    return rig


async def _runs_as_changed(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, change: str, *, when: str
) -> None:
    if when == "continued":
        first = await rig.turn()
        ((claims, answer),) = rig.sent
        assert HOLD_CLAIM not in claims and answer == "allowed", "an unchanged turn goes through"
        pinned = first.admission.backend_counterpart is not None
        saved = first.admission.backend_revision_origin == "agent"
        assert pinned is saved, "on the copy admission pinned"
        again = await rig.prepare()
        assert again.reused and again.ma_session_id == first.ma_session_id
    if when == "admitted":
        prepared = await rig.turn(admitted_before=change)
        stamp = origin_stamp(prepared)
        assert stamp["shared_channel"] is (change == "shared"), "the row says what the key does"
        assert stamp["sender_foreign"] is (change == "foreign")
        as_admin = replace(prepared.admission, effective_is_admin=True)
        assert as_admin.is_admin is (change == "sealed"), "a hold found here ends admin authority"
    else:
        await rig.told_to_wait(monkeypatch, change, call=1)
        await rig.turn()
    claims, answer = rig.sent[-1]
    if change == "sealed":
        assert claims[SEAL_CLAIM] == [ROOM]
    else:
        assert HOLD_CLAIM in claims and answer == "held"


async def _step_keeps_its_own(rig: _Rig, router: Any) -> None:
    """A workflow step's skill and tools, pinned for it, are still the turn's after a change that
    made preparation leave the pin. With nothing changed the pin holds: other skills than it was
    taken for, or an agent edited since, are refused as before."""
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as packed:
        packed.writestr("SKILL.md", "---\nname: skill-step\ndescription: Fixture.\n---\nUse it.\n")
    serve_skill(router, "skill_step", archive.getvalue(), version="7")
    skill = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_step", version="7")
    request, plain = rig.request, await rig.admitted()
    run = WorkflowExecution(uuid.uuid4(), uuid.uuid4())
    running = current_execution.set(run)
    try:
        step = replace(plain, channel_skills=(*plain.channel_skills, skill))
        with pytest.raises(AdmissionDenied) as moved:
            await rig.bind(step)
        assert moved.value.reason == "backend_unsupported"
        pin = await counterpart_pin(
            request.deps,
            step,
            tenant_id=request.tenant_id,
            platform=request.platform,
            external_user_id=request.external_user_id,
            thread_id=request.thread_id,
            now=datetime.now(UTC),
        )
        assert pin is not None
        step = replace(step, backend_counterpart=pin)
        edited = plain.agent.model_copy(update={"system": "Edited.", "version": 99})
        router.add_agent(edited)
        router.routes.insert(0, router.routes.pop())  # the first route answers
        with pytest.raises(AdmissionDenied) as stale:
            await rig.bind(step)
        assert stale.value.reason == "backend_unsupported"
        router.routes.pop(0)
        await rig.change("shared")
        prepared = await rig.bind(step)
        await rig.run(prepared)
    finally:
        current_execution.reset(running)
    native = prepared._native_spec
    assert native is not None and native.model == pin.agent.spec.model
    assert skill in prepared.admission.channel_skills
    (server,) = native.mcp_servers
    assert "complete_step" in server.tool_policy["allowed_tools"]
    # Its tools are refused here whatever the hold: no such run is running.
    claims, _ = rig.sent[-1]
    assert claims["workflow_run_id"] == str(run.run_id)
    assert HOLD_CLAIM in claims


def _known_to_the_provider(switched: Any) -> None:
    request, router = switched[0], switched[5]
    router.add_agent_list(request.admission.agent)
    router.add_environment_list(request.admission.environment)


async def _gemini(switched, template, app, monkeypatch, *, tied=False) -> _Rig:
    _known_to_the_provider(switched)
    rig = await _started(template[0], gemini_prepare, app, tied=tied)
    original = httpx.MockTransport.handle_async_request

    async def read(self, call):
        rig.asked(call)
        if call.method == "POST" and "interactions" in call.url.path:
            (tool,) = [t for t in json.loads(call.content)["tools"] if t["type"] == "mcp_server"]
            await rig.arrived(tool["headers"]["Authorization"].removeprefix("Bearer "))
        return await original(self, call)

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", read)
    return rig


@pytest.mark.parametrize("switched_request", [GEMINI], indirect=True)
@pytest.mark.parametrize(("change", "when"), CASES)
async def test_gemini(
    gemini_template,  # noqa: F811
    switched_request,
    source_mcp,
    monkeypatch,
    change,
    when,
):
    rig = await _gemini(switched_request, gemini_template, source_mcp, monkeypatch)
    await _runs_as_changed(rig, monkeypatch, change, when=when)


@pytest.mark.parametrize("switched_request", [GEMINI], indirect=True)
async def test_gemini_between_its_two_rechecks(
    gemini_template,  # noqa: F811
    switched_request,
    source_mcp,
    monkeypatch,
):
    """An agent tied to the room asks before it publishes already: only the hold is new. The
    session is made by then; the agent's keys file is not placed in it."""
    rig = await _gemini(switched_request, gemini_template, source_mcp, monkeypatch, tied=True)
    placed: list[Any] = []

    async def keys(request: Any) -> None:
        placed.append(request)

    monkeypatch.setattr(gemini_prepare, "turn_env_file", keys)
    await rig.told_to_wait(monkeypatch, "shared", call=2)
    assert not placed
    await rig.turn()
    assert placed


@pytest.mark.parametrize("switched_request", [GEMINI], indirect=True)
async def test_a_routine_into_a_thread_sealed_since_its_admission(
    gemini_template,  # noqa: F811
    switched_request,
    source_mcp,
    monkeypatch,
):
    """The routine's grant names the channel only; the thread it posts to is sealed on its own."""
    rig = await _gemini(switched_request, gemini_template, source_mcp, monkeypatch)
    admission = await rig.routine()
    assert admission.grant is not None and admission.grant.thread_id is None
    assert not admission.origin_seal_ids
    await rig.change("thread sealed")
    await rig.run(await rig.bind(admission))
    claims, _ = rig.sent[-1]
    assert claims[SEAL_CLAIM] == [f"{ROOM}:{rig.request.thread_id}"]


async def _openai(switched, template, app) -> _Rig:
    _known_to_the_provider(switched)
    request, _, wire, _ = template
    rig = await _started(request, openai_host, app)

    async def read(call):
        rig.asked(call)
        where = call.url.path.removeprefix("/v1")
        if call.method == "POST" and where.endswith("/events"):
            await rig.arrived(bearer(wire.vault_credential["auth"]))

    wire.receiver_probe = read
    return rig


@pytest.mark.parametrize("switched_request", [OPENAI], indirect=True)
@pytest.mark.parametrize(("change", "when"), CASES)
async def test_openai(
    openai_template,  # noqa: F811
    switched_request,
    source_mcp,
    monkeypatch,
    change,
    when,
):
    rig = await _openai(switched_request, openai_template, source_mcp)
    await _runs_as_changed(rig, monkeypatch, change, when=when)


@pytest.mark.parametrize("switched_request", [OPENAI], indirect=True)
async def test_openai_right_before_it_creates_the_session(
    openai_template,  # noqa: F811
    switched_request,
    source_mcp,
    monkeypatch,
):
    """The creation is on record by then, for a plan the next try no longer has: a held workflow
    step has fewer tools."""
    rig = await _openai(switched_request, openai_template, source_mcp)
    openai_template[2].distinct_creates = True  # another set of tools is another agent there
    run = WorkflowExecution(uuid.uuid4(), uuid.uuid4())
    running = current_execution.set(run)
    try:
        await rig.told_to_wait(monkeypatch, "shared", call=2)
        assert not rig.made
        await rig.turn()
    finally:
        current_execution.reset(running)
    assert [path.endswith("/sessions") for path in rig.made].count(True) == 1
    ((claims, _),) = rig.sent
    assert claims["workflow_run_id"] == str(run.run_id) and HOLD_CLAIM in claims


@pytest.mark.parametrize("switched_request", [OPENAI], indirect=True)
async def test_openai_replacing_a_session_for_longer_than_it_held_the_conversation(
    openai_template,  # noqa: F811
    switched_request,
    source_mcp,
    monkeypatch,
):
    """Carrying the old conversation outlasts the lease, and the room is shared meanwhile. No
    creation is on record then, so the next message, whose plan differs, makes its session."""
    rig = await _openai(switched_request, openai_template, source_mcp)
    openai_template[2].distinct_creates = True
    carried = replace_binding.read_turns

    async def creates() -> set[str]:
        async with rig.request.deps.sessionmaker() as db:
            keys = select(MuxOperation.key).where(MuxOperation.key.startswith("openai:prepare:"))
            return set(await db.scalars(keys))

    others = await creates()

    async def slowly(*args: Any) -> Any:
        turns = await carried(*args)
        await rig.change("shared")
        async with rig.request.deps.sessionmaker.begin() as db:
            past = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
            leases = [row for row in await db.scalars(select(ThreadLease)) if row.active]
            (held,) = (row for row in leases if row.active["holder"].startswith("binding-change:"))
            held.active = {**held.active, "expires_at": past}
        return turns

    running = current_execution.set(WorkflowExecution(uuid.uuid4(), uuid.uuid4()))
    try:
        await rig.turn()
        before = await creates()
        kept = await rig.kept()
        with monkeypatch.context() as patched:
            patched.setattr(replace_binding, "read_turns", slowly)
            with pytest.raises((StaleFence, SessionBusyError)):
                await rig.bind(await rig.admitted(), reuse_existing=False)
        assert await creates() == before and len(before - others) == 1
        assert await rig.kept() == kept
        await rig.turn()
        assert len(await creates() - before) == 1
    finally:
        current_execution.reset(running)
    assert [path.endswith("/sessions") for path in rig.made].count(True) == 2
    assert HOLD_CLAIM in rig.sent[-1][0]


@pytest.mark.parametrize("switched_request", [GEMINI], indirect=True)
async def test_a_gemini_step_keeps_its_own(
    gemini_template,  # noqa: F811
    switched_request,
    source_mcp,
    monkeypatch,
):
    rig = await _gemini(switched_request, gemini_template, source_mcp, monkeypatch)
    await _step_keeps_its_own(rig, switched_request[5])


@pytest.mark.parametrize("switched_request", [OPENAI], indirect=True)
async def test_an_openai_step_keeps_its_own(
    openai_template,  # noqa: F811
    switched_request,
    source_mcp,
):
    rig = await _openai(switched_request, openai_template, source_mcp)
    await _step_keeps_its_own(rig, switched_request[5])


@pytest.mark.parametrize("composed", ["postgres"], indirect=True)
@pytest.mark.parametrize(("change", "when"), CASES)
async def test_selfhosted(composed, monkeypatch, change, when):  # noqa: F811
    rig = await _selfhosted(composed, monkeypatch)
    await _runs_as_changed(rig, monkeypatch, change, when=when)


@pytest.mark.parametrize("composed", ["postgres"], indirect=True)
async def test_selfhosted_with_an_agent_of_the_teams_own(composed, monkeypatch):  # noqa: F811
    """An agent saved on a self-hosted model runs on a copy admission pinned. Where a channel
    chose the provider, admission pins none."""
    rig = await _selfhosted(composed, monkeypatch, answering="other")
    await _runs_as_changed(rig, monkeypatch, "shared", when="continued")


@pytest.mark.parametrize("composed", ["postgres"], indirect=True)
@pytest.mark.parametrize("sealed", ["thread", "channel", None])
async def test_a_selfhosted_routine_where_its_environment_limits_the_network(
    composed,  # noqa: F811
    monkeypatch,
    sealed,
):
    """The harness's network is its host's: a sealed place whose environment limits it is
    refused, a thread sealed before the fire as its channel is."""
    rig = await _selfhosted(composed, monkeypatch, answering="other")
    thread = f"{ROOM}:{rig.request.thread_id}"
    await rig.policy(*{"thread": (thread,), "channel": (ROOM,), None: ()}[sealed])
    network = BetaLimitedNetwork(
        type="limited",
        allowed_hosts=["example.com"],
        allow_mcp_servers=False,
        allow_package_managers=False,
    )
    limited = EMPTY_CLOUD_CONFIG.model_copy(update={"networking": network})
    environment = ma_environment(tenant_id=TENANT, config=limited)
    records = MARouter()
    records.add_agent_list()
    records.add("GET", r"/v1/skills", lambda _request, _match: list_response([]))
    records.add_environment(environment)
    fake = build_fake_anthropic(records.dispatch)
    rig.request = replace(rig.request, deps=replace(rig.request.deps, anthropic=fake))
    admission = replace(await rig.routine(), environment=environment)
    if sealed is None:
        await rig.bind(admission)
        return
    with pytest.raises(AdmissionDenied) as refused:
        await rig.bind(admission)
    assert refused.value.cause == "network_limits" and not rig.made


async def _selfhosted(stack: Any, monkeypatch: pytest.MonkeyPatch, *, answering="test") -> _Rig:
    request, wire, _, _ = stack
    request = await _harness_setup(request, monkeypatch, answering)
    wire.capabilities += ["deny_message"]
    rig = await _started(request, selfhosted_host, _mcp_server(request))
    original = httpx.AsyncClient.request

    async def http(self, method, url, **kwargs):
        if isinstance(self._transport, httpx.ASGITransport):
            return await original(self, method, url, **kwargs)
        call = httpx.Request(method, url, json=kwargs.get("json"), headers=kwargs["headers"])
        rig.asked(call)
        if method == "POST" and call.url.path == "/v0/turns":
            header = call.headers["X-Daimon-MCP-Authorization"]
            await rig.arrived(header.removeprefix("Bearer "))
        response = wire.handle(call)
        response.request = call
        return response

    monkeypatch.setattr(httpx.AsyncClient, "request", http)
    return rig


async def _harness_setup(request: Any, monkeypatch: pytest.MonkeyPatch, answering: str) -> Any:
    """The team's harness with the records production keeps: agent, environment, setup, models.
    The channel chose the harness; an `answering` agent other than its "test" did, for itself."""
    sessions = request.deps.sessionmaker
    model = ModelRef(provider="selfhosted", id="gpt-6-luna")
    async with sessions.begin() as db:
        tenant = await get_tenant(db, TENANT)
        assert tenant is not None
        await make_account(db, tenant=tenant, id=ACCOUNT)
        await make_tenant_config(db, tenant=tenant, agent_name=answering, environment_name="test")
        if answering == "test":
            await mux_state.put_config_revision(db, REVISION)
    agent = await SelfHostedAgents(sessions).create(
        SCOPE, AgentSpec(name="test", model=model), key="agent"
    )
    harness = {
        "harness_url": "https://harness",
        "auth_mode": "bearer_env",
        "auth_ref": "DAIMON_SELFHOSTED__HARNESS_TOKEN_TEST",
    }
    if answering != "test":
        await create_owned_record(
            sessions,
            AgentSpec(name=answering, system="Synthetic instructions", model=model),
            scope=owned_scope(TENANT, None),
            tenant_id=TENANT,
        )
    environment = await SelfHostedEnvironments(sessions).create(
        SCOPE,
        EnvironmentSpec(
            name="test",
            execution="self_hosted",
            native_config=ExtensionConfig(
                namespace="selfhosted.environment", version=1, value=harness
            ),
        ),
        key="environment",
    )
    price = {"input": "2", "output": "10", "cache_read": "0.5", "source": "table"}
    entry = ModelEntry.model_validate(
        {
            "id": model.id,
            "provider": "test",
            "name": "Luna",
            "supports": ["tools"],
            "price": price | {"as_of": "2026-01-01T00:00:00Z"},
        }
    )
    setup = SelfHostedSetupRow(
        tenant_id=TENANT,
        environment_id=environment.ref.id,
        agent_id=agent.ref.id,
        harness_origin="https://harness",
        auth_ref=harness["auth_ref"],
        default_model=model.id,
    )
    row = catalog_row(
        entry, tenant_id=TENANT, environment_id=environment.ref.id, now=datetime.now(UTC)
    )
    async with sessions.begin() as db:
        await selfhosted_catalog.upsert_setup(db, setup)
        await selfhosted_catalog.replace_models(db, setup, [row])
    secret = "offline-test-signing-material-32-bytes"
    monkeypatch.setenv("DAIMON_DATABASE__URL", os.environ["DAIMON_DATABASE__TEST_URL"])
    monkeypatch.setenv("DAIMON_SELFHOSTED__HARNESS_TOKEN_TEST", "offline")
    monkeypatch.setenv("DAIMON_MCP__JWT_SECRET", secret)
    config = request.admission.config.model_copy(update={"agent_name": answering})
    return replace(
        request,
        admission=replace(request.admission, config=config),
        deps=replace(
            request.deps,
            anthropic=_records_only_anthropic(),
            public_url="https://mcp.example/mcp",
            mcp=McpSettings(public_url="https://mcp.example/mcp", jwt_secret=SecretStr(secret)),
            turn_runtimes={},
            turn_runtime_factory=build_channel_runtime,
            agent_backends=True,
        ),
    )
