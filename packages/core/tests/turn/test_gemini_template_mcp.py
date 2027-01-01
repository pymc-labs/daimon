"""A Gemini agent template keeps Daimon's MCP tools with a per-turn in-memory credential.

A template row ("root_materialization" + "template_capabilities": "mcp") has no
operator capability inputs: capture represents the source's daimon-mcp toolset
from its live catalogue, consent keeps it (code runs in Gemini's sandbox), the
host publishes the counterpart once, and each turn mints one registered caller
credential in memory that `finalize` revokes. Only the HTTP edge is
replaced; the MCP catalogue is the real verifier and middleware.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import io
import json
import os
import re
import tarfile
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any

import httpx
import jwt
import pytest
from daimon.core.errors import TurnError
from daimon.core.mcp_auth import NO_CONFIRMATION_LABEL, token_jti
from daimon.core.own_tools import LEAD_INTAKE_STEP_TOOLS
from daimon.core.stores import mux_state
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.gemini_deployment import GeminiPlan
from daimon.core.turn.prepare import CONTINUED, admitted_session_scope
from daimon.core.turn.runtime_manifest import read_preparation_counterpart
from daimon.core.turn.runtimes import build_channel_runtime, scope_channel_runtimes
from daimon.testing.coordination import wait_parked
from daimon.testing.eventually import eventually
from daimon.testing.settings_mock import bare_settings
from mux.contracts.config import ConfigRevision
from mux.contracts.resources import EnvironmentSpec
from mux.drivers.gemini.flash import FLASH_PRIMARY
from mux.errors import ScopeViolation
from mux.testing.skill_bundles import large_skill_files
from sqlalchemy import event
from structlog.testing import capture_logs

from ..test_agent_backend import owned as owned
from .conftest import statement_counts
from .test_declared_drop_preparation import NOTHING_SERVED, isolated_params
from .test_declared_drop_preparation import switched_request as switched_request
from .test_gemini_codec import interaction
from .test_gemini_full_source import (
    CUSTOM,
    PARAMS,
    UNSEEDED_BUILT_INS,
    default_skill_bundles,
    serve_source_skill,
)
from .test_gemini_full_source import source_mcp as source_mcp
from .test_gemini_runtime_transport import clients_for
from .test_openai_template_mcp import (
    assert_an_isolated_turn_ran,
    assert_isolated_like_claude,
    isolated_representations,
)
from .test_template_dm_claims import hosted_claims_from_prepared, hosted_template_mint_case

AGENT_READS_UNSEEN: list[bool] = []
"""Agent reads Google answers not found while it holds the agent (one per entry)."""


def _naming(
    policies: dict[str, str | None],
    *,
    default: str = "always_allow",
    default_on: bool = False,
    twice: tuple[str, ...] = (),
) -> dict[str, Any]:
    """An agent whose Daimon toolset turns on only the tools it names, or with `default_on`
    the rest too; None is turned off. One in `twice` is named again, turned off."""
    off = {"enabled": False, "permission_policy": {"type": default}}
    configs = [
        {"name": name, **off}
        if policy is None
        else {"name": name, "enabled": True, "permission_policy": {"type": policy}}
        for name, policy in [*policies.items(), *((name, None) for name in twice)]
    ]
    rest = {**off, "enabled": default_on}
    toolset = {**PARAMS["tools"][1], "default_config": rest, "configs": configs}
    return {**PARAMS, "tools": [PARAMS["tools"][0], toolset]}


@pytest.fixture
async def template(switched_request, source_mcp, monkeypatch, tmp_path, request):
    from daimon.core.channel_backend import AgentBackendService

    AGENT_READS_UNSEEN.clear()
    from daimon.core.scope import DeploymentDefault
    from daimon.testing.asgi import mcp_session

    # "unreadable_mcp": the source's MCP catalogue refuses the read at consent, so
    # the confirmed switch declares the MCP drop (the J2/J3 copy's path).
    unreadable_mcp = getattr(request, "param", None) == "unreadable_mcp"
    # "relay": the connector relay is on from consent onward.
    relay = getattr(request, "param", None) == "relay"
    request, service, source, actor, accepted, router, *_ = switched_request
    sessions = request.deps.sessionmaker
    router.add_environment_list(request.admission.environment)
    # The OpenAI code-default template sizes the source's custom skills at capture.
    for name, _bundle, _version, data in default_skill_bundles():
        serve_source_skill(router, name, data)
    scope = admitted_session_scope(
        request.admission, tenant_id=request.tenant_id, session_id="preparation"
    )
    request = replace(
        request,
        scope=scope,
        admission=replace(
            request.admission,
            origin_channel_id=request.admission.backend_revision.channel.channel_id,
        ),
        now=lambda: datetime.now(UTC),
        deadline=datetime.now(UTC) + timedelta(seconds=30),
        deps=replace(
            request.deps,
            deployment_default=DeploymentDefault(
                agent_name=source.name, environment_name="test-env"
            ),
            turn_runtimes={},
            turn_runtime_factory=build_channel_runtime,
            state_store=PostgresStateStore(sessions),
            **({"settings": bare_settings()} if relay else {}),
        ),
    )
    if relay:
        from daimon.core.features import snapshot

        monkeypatch.setattr(snapshot, "deployment_on", lambda _s, k, _p: k == "mcp_connector_relay")
    # `native` is the agent made last; Google holds each under its own id.
    native, held, calls, posts = {}, {}, [], []
    made: list[str] = []  # environments made before a first interaction

    def environments(call):
        # Gemini's environment API, for the large skills a session uploads.
        target = call.url.path.partition("/files/")[2].rstrip("/") + "/"
        if call.method == "POST":
            made.append(f"env-{len(calls)}")
            return httpx.Response(200, json={"id": made[-1]})
        if call.method == "GET":
            files = [
                {"path": p, "type": "FILE", "size_bytes": str(s)}
                for p, s in _uploaded(calls).items()
                if p.startswith(target)
            ]
            return httpx.Response(200, json={"files": files})
        return httpx.Response(200, json={})

    def ran(id_):
        # An interaction runs in the environment made for its session, if any.
        return interaction(id_) | ({"environment_id": made[-1]} if made else {})

    def handle(call):
        calls.append(call)
        if "/environments" in call.url.path:
            return environments(call)
        if call.url.path.startswith("/v1beta/agents"):
            if call.method == "POST":
                made_now = json.loads(call.content)
                native.clear()
                native.update(made_now)
                held[made_now["id"]] = made_now
                return httpx.Response(200, json=made_now)
            if not native:  # A test emptied it: another project's key.
                held.clear()
            found = held.get(call.url.path.rsplit("/", 1)[-1])
            if found is None or (AGENT_READS_UNSEEN and AGENT_READS_UNSEEN.pop()):
                # Google has no such agent, or not yet for this read (a concurrent turn
                # makes it before the next one).
                return httpx.Response(404, json={"error": {"message": "not found"}})
            return httpx.Response(200, json=found)
        if call.method == "POST":
            posts.append(json.loads(call.content))
            return httpx.Response(200, json=ran(f"turn-{len(posts)}"))
        return httpx.Response(200, json=ran(call.url.path.rsplit("/", 1)[-1]))

    async def catalogue(call):
        assert call.url.host == "mcp.invalid"
        body = json.loads(call.content)
        if body["method"] == "notifications/initialized":
            return httpx.Response(202)
        result: dict[str, object] = {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "serverInfo": {"name": "offline", "version": "1"},
        }
        if body["method"] == "tools/list":
            if unreadable_mcp:
                return httpx.Response(403, json={"error": "refused"})
            token = call.headers["Authorization"].removeprefix("Bearer ")
            result = (await mcp_session(source_mcp, token=token, method="tools/list"))["result"]
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    real = httpx.AsyncClient  # captured before the SDK edge is replaced
    clients = clients_for(monkeypatch, handle)
    sdk_client = httpx.AsyncClient

    class RouteClient(sdk_client):
        def __init__(self, **kwargs):
            if "verify" in kwargs and "transport" not in kwargs:
                # Preserve the real SDK's explicit network-policy assertion.
                super().__init__(**kwargs)
            else:
                kwargs.setdefault("transport", httpx.MockTransport(catalogue))
                real.__init__(self, **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", RouteClient)
    revision = request.admission.backend_revision
    plan = GeminiPlan(
        profile=revision.profile,
        tenant_id=scope.tenant_id,
        platform="*",
        channel_id="*",
        account_id="*",
        configuration_grant={
            "profiles": ["gemini.inline_reuse"],
            "models": list(dict.fromkeys([FLASH_PRIMARY, revision.model])),
            "thread_modes": ["per_caller"],
            "requires": {},
        },
        project="project",
        api_key_env="OFFLINE_TEMPLATE_GEMINI_KEY",
        records_path=tmp_path / "records.sqlite",
        holds_path=tmp_path / "holds.sqlite",
        hold_usd="0.05",
        cap_usd="0.25",
        agent_name="template-label",
        tools=(),
        environment=EnvironmentSpec(name="remote"),
        root_materialization=True,
        template_capabilities="mcp",
    )
    manifest = tmp_path / "runtime.json"
    manifest.write_text(json.dumps([plan.model_dump(mode="json")]))
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(manifest))
    monkeypatch.setenv(plan.api_key_env, "offline-template")

    consenting = AgentBackendService(
        sessions, enabled=True, capture_source=_bound_capture(request, actor)
    )
    from mux.profiles import backend_selection

    # The admitted revision's model: the provider default unless a test picked one.
    picked = None if revision.model == backend_selection("gemini").model else revision.model
    quote = await consenting.preview(source, "gemini", picked)
    confirmed = await consenting.set_backend(
        source,
        "gemini",
        accepted.local,
        actor,
        model=picked,
    )
    linked = ConfigRevision.create(revision.channel, 2, revision)
    async with sessions.begin() as db:
        await mux_state.put_config_revision(db, linked, origin="agent", agent_revision=confirmed)
    request = replace(request, admission=replace(request.admission, backend_revision=linked))
    calls.clear()
    yield request, quote, native, calls, posts
    await request.deps.provider_clients.aclose()
    assert all(client.is_closed for client in clients)


def _uploaded(calls) -> dict[str, int]:
    """Each file the environment uploads placed, with its size."""
    placed = {}
    for call in calls:
        if call.method == "PUT":
            target = call.url.path.partition("/files/")[2]
            with tarfile.open(fileobj=io.BytesIO(call.content), mode="r:gz") as tar:
                placed.update({target + m.name: m.size for m in tar.getmembers() if m.isfile()})
    return placed


def _bound_capture(request, actor):
    """The preview's capture, bound to this turn's verified place and person."""
    from daimon.core.authz import Place
    from daimon.core.scope import ScopeContext
    from daimon.core.turn.admission import capture_backend_source

    async def capture(actual_source):
        return await capture_backend_source(
            request.deps,
            actual_source,
            context=ScopeContext(
                tenant_id=request.tenant_id,
                account_id=request.admission.account_id,
                platform=request.platform,
                channel_id=request.admission.origin_channel_id,
                thread_id=request.thread_id,
            ),
            subject=actor.subject,
            place=Place(
                channel_id=request.thread_id, parent_channel_id=request.admission.origin_channel_id
            ),
            is_dm=False,
            slack_turn_context_id=None,
            private_dm_id=None,
            external_user_id=request.external_user_id,
        )

    return capture


async def _prepared(request):
    scoped, lookup = scope_channel_runtimes(request)
    selected = await read_preparation_counterpart(scoped)
    return selected, lookup.resolved


@pytest.mark.parametrize(
    "switched_request", [{**PARAMS, "dm_signing": True, "platform": "discord"}], indirect=True
)
@pytest.mark.parametrize(
    "case",
    [
        "off",
        "eligible",
        "no_server",
        "pinned",
        "mismatch",
        "room_turn",
        "room_job",
        "other_platform",
        "wrong_provider",
    ],
)
async def test_hosted_dm_facts_pass_through_gemini_template_mint(template, case):
    await hosted_template_mint_case(template, _prepared, _connection, case)


@pytest.mark.parametrize(
    "switched_request", [{**PARAMS, "dm_signing": True, "platform": "discord"}], indirect=True
)
@pytest.mark.parametrize(
    "kind", ["dm_timer", "room_timer", "watch_report", "room_job", "workflow_step"]
)
async def test_continuation_preparation_has_no_owner_dm_credential(
    template, switched_request, monkeypatch, kind
):
    """The real timer/watch entrypoints decide their admission before hosted binding."""
    from decimal import Decimal
    from functools import partial

    from daimon.adapters.scheduler.workflows.lane_turn import (
        _with_step,  # pyright: ignore[reportPrivateUsage]
    )
    from daimon.core import direct_messages, provider_routine
    from daimon.core.authz import build_subject
    from daimon.core.config import McpIdentitySettings
    from daimon.core.direct_messages import DirectMessageAccessRevoked
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.execution_grant import WorkflowExecution, current_execution, lane_grant
    from daimon.core.headless_runner import StepTurn
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.stores import tenant_ledger
    from daimon.core.stores.direct_messages import set_dm_agent_name, set_dm_enabled
    from daimon.core.stores.domain import Role
    from daimon.core.turn.unattended_capabilities import StepTools
    from daimon.testing.builders import new_routine
    from daimon.testing.factories import make_platform_principal, make_task_continuation
    from daimon.testing.shared_helpers import door_settings

    request, *_ = template
    router = switched_request[5]
    router.add_agent_list(request.admission.agent)
    router.add_environment_list(request.admission.environment)

    async def member(*_args):
        return Membership(is_member=True, is_admin=False)

    server = door_settings("company-data").mcp_identity.doors[0]
    identity = McpIdentitySettings.model_validate(
        {"servers": [server.model_dump(mode="json") | {"channel_scoped": False}]}
    )
    deps = replace(
        request.deps,
        settings=bare_settings().model_copy(
            update={
                "features": {"provider_dm_signing": "on"},
                "mcp": request.deps.mcp,
                "mcp_identity": identity,
            }
        ),
        public_url=str(request.deps.mcp.public_url),
        membership_resolver=CachedMembershipResolver(member),
    )
    assert eligible_door_registrations(deps.settings)
    async with deps.sessionmaker.begin() as db:
        from daimon.core._models import Account, Tenant

        tenant = await db.get(Tenant, request.tenant_id)
        account = await db.get(Account, request.admission.account_id)
        assert tenant is not None and account is not None
        await tenant_ledger.insert_entry(
            db,
            tenant_id=request.tenant_id,
            delta_usd=Decimal("10.00"),
            reason="trial",
            idempotency_key=f"trial:{request.tenant_id}",
        )
        await make_platform_principal(
            db,
            platform="discord",
            external_id=request.external_user_id,
            tenant=tenant,
            account=account,
        )
        await set_dm_enabled(db, tenant_id=request.tenant_id, enabled=True)
        await set_dm_agent_name(
            db, tenant_id=request.tenant_id, agent_name=request.admission.agent.name
        )
        if kind in ("room_job", "workflow_step"):
            row = await new_routine(
                db,
                request.tenant_id,
                created_by_user_id=request.external_user_id,
                agent_id=request.admission.agent.id,
                agent_name=request.admission.agent.name,
                destination_kind="channel",
                destination_id="room",
            )
        else:
            row = await make_task_continuation(
                db,
                tenant_id=request.tenant_id,
                platform="discord",
                parent_channel_id="room" if kind == "room_timer" else "dm",
                thread_id=f"dm:{uuid.uuid4()}",
                requester_account_id=request.admission.account_id,
                requester_external_user_id=request.external_user_id,
                target_ma_agent_id=request.admission.agent.id,
                target_name=request.admission.agent.name,
                reason="watch_report" if kind == "watch_report" else "timer",
                idempotency_key=uuid.uuid4(),
            )

    class Prepared(Exception):
        pass

    claims: list[dict[str, object]] = []
    original = direct_messages.bind_session

    async def inspect(*args, **kwargs):
        prepared = await original(*args, **kwargs)
        try:
            claims.append(await hosted_claims_from_prepared(prepared, tenant_id=request.tenant_id))
        finally:
            if prepared._finalize is not None:
                await prepared._finalize()
        raise Prepared

    monkeypatch.setattr(direct_messages, "bind_session", inspect)
    monkeypatch.setattr(provider_routine, "bind_session", inspect)
    if kind == "watch_report":
        opened: list[bool] = []

        async def open_dm() -> str:
            opened.append(True)
            return "dm:opened"

        with pytest.raises(DirectMessageAccessRevoked) as refused:
            await direct_messages.run_dm_watch(
                deps,
                row,
                owner_user_id=request.external_user_id,
                prompt="report",
                source=None,
                budget_channel_id=None,
                open_dm=open_dm,
            )
        assert refused.value.reason == direct_messages.MANAGED_AGENTS_ONLY
        assert opened == [], "a refused hosted watch report never opens the owner's DM"
        assert not claims, "a hosted watch report is refused before a credential exists"
    else:
        with pytest.raises(Prepared):
            if kind == "dm_timer":
                await direct_messages.run_dm_timer(deps, row, prompt="reminder")
            elif kind == "room_job":
                fire = current_execution.set((row.id, uuid.uuid4()))
                try:
                    admission = await provider_routine.admit_provider_routine(
                        deps,
                        row,
                        platform="discord",
                        owner=request.external_user_id,
                        subject=build_subject(
                            is_admin=False,
                            platform_user_id=request.external_user_id,
                            verified_membership=True,
                        ),
                        sandbox=None,
                    )
                    await provider_routine.run_provider_routine(
                        deps,
                        admission,
                        routine_id=row.id,
                        tenant_id=request.tenant_id,
                        platform="discord",
                        owner=request.external_user_id,
                        prompt="room job",
                    )
                finally:
                    current_execution.reset(fire)
            elif kind == "workflow_step":
                workflow_run_id, lane = uuid.uuid4(), "main"
                scope_id = provider_routine.workflow_scope_thread(workflow_run_id, lane)

                async def on_session(_id: str) -> None:
                    return None

                step = StepTurn(
                    tools=StepTools(frozenset()),
                    decide=lambda approval: approval,
                    workflow_run_id=workflow_run_id,
                    workflow_step_id=uuid.uuid4(),
                    on_session=on_session,
                )
                held = current_execution.set(
                    WorkflowExecution(workflow_run_id, lane_grant(workflow_run_id, lane))
                )
                try:
                    admission = await provider_routine.admit_provider_routine(
                        deps,
                        row,
                        platform="discord",
                        owner=request.external_user_id,
                        subject=build_subject(
                            is_admin=False,
                            platform_user_id=request.external_user_id,
                            verified_membership=True,
                        ),
                        sandbox=None,
                        step=partial(_with_step, step=step),
                        scope_id=scope_id,
                    )
                    await provider_routine.run_provider_routine(
                        deps,
                        admission,
                        routine_id=row.id,
                        tenant_id=request.tenant_id,
                        platform="discord",
                        owner=request.external_user_id,
                        prompt="workflow step",
                        scope_id=scope_id,
                        on_session=step.on_session,
                    )
                finally:
                    current_execution.reset(held)
            else:
                await direct_messages.run_channel_timer(
                    deps, row, prompt="reminder", role=Role.USER
                )
        assert len(claims) == 1
        if kind == "room_job":
            assert claims[0]["routine_id"] == str(row.id)
        if kind == "workflow_step":
            assert claims[0]["workflow_run_id"] == str(workflow_run_id)
            assert "routine_id" not in claims[0]
        assert "dm_routine" not in claims[0] and "session_kind" not in claims[0]


@pytest.mark.parametrize(
    "switched_request", [{**PARAMS, "dm_signing": True, "platform": "discord"}], indirect=True
)
async def test_job_wake_preparation_mints_no_owner_dm_facts(
    template, switched_request, monkeypatch
):
    """The Discord long-job wake binds its hosted session without routine authority."""
    from decimal import Decimal

    from daimon.adapters.discord import bot as bot_module
    from daimon.core.config import McpIdentitySettings
    from daimon.core.continuity.continuation import ContinuationDecision
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.stores import tenant_ledger
    from daimon.testing.discord_builders import discord_runtime
    from daimon.testing.factories import make_platform_principal, make_task_continuation
    from daimon.testing.shared_helpers import door_settings

    from packages.adapters.discord.tests.harness import make_bot
    from packages.adapters.discord.tests.test_continuation_dispatch_entry import (
        _make_guild,  # pyright: ignore[reportPrivateUsage]
        _make_member,  # pyright: ignore[reportPrivateUsage]
        _make_thread,  # pyright: ignore[reportPrivateUsage]
    )
    from packages.adapters.discord.tests.watch_fixtures import WatchDiscordRest

    request, *_ = template
    router = switched_request[5]
    router.add_agent_list(request.admission.agent)
    router.add_environment_list(request.admission.environment)
    server = door_settings("company-data").mcp_identity.doors[0]
    identity = McpIdentitySettings.model_validate(
        {"servers": [server.model_dump(mode="json") | {"channel_scoped": False}]}
    )
    settings = bare_settings().model_copy(
        update={
            "features": {"provider_dm_signing": "on"},
            "mcp": request.deps.mcp,
            "mcp_identity": identity,
        }
    )
    assert eligible_door_registrations(settings)

    async def member(*_args):
        return Membership(is_member=True, is_admin=False)

    deps = replace(
        request.deps,
        settings=settings,
        public_url=str(request.deps.mcp.public_url),
        membership_resolver=CachedMembershipResolver(member),
    )
    async with deps.sessionmaker.begin() as db:
        from daimon.core._models import Account, Tenant

        tenant = await db.get(Tenant, request.tenant_id)
        account = await db.get(Account, request.admission.account_id)
        assert tenant is not None and account is not None
        tenant.external_id = "710000099"
        await make_platform_principal(
            db, platform="discord", external_id="555", tenant=tenant, account=account
        )
        await tenant_ledger.insert_entry(
            db,
            tenant_id=request.tenant_id,
            delta_usd=Decimal("10.00"),
            reason="trial",
            idempotency_key=f"trial:{request.tenant_id}",
        )
        row = await make_task_continuation(
            db,
            tenant_id=request.tenant_id,
            platform="discord",
            parent_channel_id="4241",
            thread_id="4242",
            requester_account_id=request.admission.account_id,
            requester_external_user_id="555",
            target_ma_agent_id=request.admission.agent.id,
            target_name=request.admission.agent.name,
            reason="job_finished",
            idempotency_key=uuid.uuid4(),
        )
    runtime = discord_runtime(
        settings=settings,
        anthropic=deps.anthropic,
        sessionmaker=deps.sessionmaker,
        deployment_default=deps.deployment_default,
        resolver_cache=deps.resolver_cache,
        turn_deps=deps,
    )
    bot = make_bot(runtime)
    WatchDiscordRest(bot)
    thread = _make_thread(guild=_make_guild(member=_make_member(admin=False)))
    bot.get_guild = lambda _id: thread.guild  # pyright: ignore[reportAttributeAccessIssue]

    class Prepared(Exception):
        pass

    claims: list[dict[str, object]] = []
    original = bot_module.bind_session

    async def inspect(*args, **kwargs):
        prepared = await original(*args, **kwargs)
        try:
            claims.append(await hosted_claims_from_prepared(prepared, tenant_id=request.tenant_id))
        finally:
            if prepared._finalize is not None:
                await prepared._finalize()
        raise Prepared

    monkeypatch.setattr(bot_module, "bind_session", inspect)
    decision = ContinuationDecision(action="dispatch", seed_user_message="job finished")
    with pytest.raises(Prepared):
        await bot._run_continuation_turn(  # pyright: ignore[reportPrivateUsage]
            row, decision, thread=thread, tenant_id=request.tenant_id, guild_id="710000099"
        )
    assert len(claims) == 1
    assert "routine_id" not in claims[0]
    assert "dm_routine" not in claims[0] and "session_kind" not in claims[0]


def _connection(selected):
    (connection,) = selected.target_spec.mcp_servers
    return connection


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_consent_keeps_daimon_tools_and_drops_only_what_gemini_lacks(template):
    _, quote, *_ = template
    assert "mcp" not in quote.declared_drops
    assert "memory" in quote.declared_drops
    # Its custom skills attach per session; the large one uploads. Only the unseeded
    # built-ins are lost.
    assert "skills" not in quote.declared_drops
    assert {d for d in quote.declared_drops if d.startswith("skill:")} == UNSEEDED_BUILT_INS
    # J6b: its execution tools map to code_execution and web search to Google
    # Search; only web fetch is a named loss, never all of its tools.
    assert "tools" not in quote.declared_drops
    assert "builtin_tool:web_fetch" in quote.declared_drops
    assert "builtin_tool:web_search" not in quote.declared_drops


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("template", ["unreadable_mcp"], indirect=True)
async def test_a_switch_that_dropped_mcp_is_served_with_no_mcp_and_no_credential(template):
    """J2/J3: a copy's confirmed switch to Gemini dropped its MCP. Its first turn on
    the MCP template is served with none, rather than refused as backend_unsupported,
    and never gets an MCP credential."""
    request, quote, native, _, _ = template
    assert "mcp" in quote.declared_drops
    selected, runtime = await _prepared(request)
    assert selected.target_spec.mcp_servers == ()
    assert not [tool for tool in native["tools"] if tool.get("type") == "mcp_server"]
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    with pytest.raises(ScopeViolation):
        await transport.mcp_secrets(request.scope, "caller-mcp:anything", "https://mcp.invalid/mcp")
    async with request.deps.sessionmaker() as db:
        live = [row for row in await _tokens(db, request) if row.revoked_at is None]
    assert live == [], "no live MCP credential is left for this turn"


def _blip(kind):
    """What the catalogue read raises when the server is briefly unreachable or busy."""
    from daimon.core.mcp_rpc import McpStatusError

    if kind == "unreachable":
        error = ValueError("MCP catalogue read failed")
        error.__cause__ = ConnectionError("MCP catalogue unreachable")
        return error
    return McpStatusError(503 if kind == "server_error" else 429)


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("kind", ["unreachable", "server_error", "rate_limited"])
async def test_a_catalogue_blip_at_a_turn_asks_for_a_retry_not_a_new_confirmation(
    template, monkeypatch, kind
):
    from daimon.core.mcp_oauth import discovery

    request, *_ = template

    async def blip(_url, _token):
        raise _blip(kind)

    monkeypatch.setattr(discovery, "list_mcp_tools", blip)
    with pytest.raises(AdmissionDenied) as refused:
        await _prepared(request)
    assert refused.value.cause == "preparation_busy", (
        "a blip is retried; it never reads as the agent losing its MCP"
    )


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("relay_agent", [False, True])
async def test_a_preview_hides_what_its_turn_hides(
    template, switched_request, monkeypatch, relay_agent
):
    """A tool Off here is never named lost: the preview reads the place's features that
    hide tools, which no backend narrows, and a relay agent's memory is Off as on its turn."""
    from daimon.core.features.model_input import HIDING_KEYS
    from daimon.core.turn import admission, runtime_manifest

    request, *_ = template
    _, _, source, actor, *_ = switched_request
    real, seen = runtime_manifest.capture_preparation_source, []

    async def spy(preparation, **kwargs):
        seen.append(preparation.admission)
        return await real(preparation, **kwargs)

    monkeypatch.setattr(runtime_manifest, "capture_preparation_source", spy)
    monkeypatch.setattr(admission, "agent_has_identity_relay", lambda *_a, **_k: relay_agent)
    await _bound_capture(request, actor)(source)
    assert seen, "the preview captured"
    for read in seen:
        assert read.toolset.hidden_daimon_tools, "default capabilities are Off: tools hidden"
        assert set(read.features.features) == set(HIDING_KEYS)
        assert read.resolved("repo_memory").locked is relay_agent


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("kind", ["unreachable", "server_error"])
async def test_a_catalogue_blip_at_a_preview_records_no_loss(
    template, switched_request, monkeypatch, kind
):
    from daimon.core.channel_backend import AgentBackendRefused
    from daimon.core.mcp_oauth import discovery

    request, *_ = template
    _, _, source, actor, *_ = switched_request

    async def blip(_url, _token):
        raise _blip(kind)

    monkeypatch.setattr(discovery, "list_mcp_tools", blip)
    with pytest.raises(AgentBackendRefused) as refused:
        await _bound_capture(request, actor)(source)
    assert (refused.value.reason, refused.value.detail) == ("source_unavailable", None), (
        "the preview says try again rather than quote MCP as lost"
    )


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("minutes_left", [None, 40])
async def test_a_template_turn_mints_one_registered_credential_and_revokes_it(
    template, minutes_left, monkeypatch
):
    from daimon.core.github_turn_router import turn_session_id
    from daimon.core.stores import github_router_sessions
    from daimon.testing.crypto import make_fernet

    request, _, native, calls, _ = template
    request = replace(request, deps=replace(request.deps, fernet=make_fernet()))
    if minutes_left is not None:
        from daimon.core.turn import template_mcp

        monkeypatch.setattr(template_mcp, "RENEW_INTERVAL_S", 0.01)
        request = replace(request, deadline=request.now() + timedelta(minutes=minutes_left))
    selected, runtime = await _prepared(request)
    assert native["tools"] and native["tools"][-1]["type"] == "mcp_server"
    assert "headers" not in native["tools"][-1], "the stored agent holds no credential"
    connection = _connection(selected)
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    token = await transport.mcp_secrets(request.scope, connection.credential_ref, connection.url)
    assert (
        await transport.mcp_secrets(request.scope, connection.credential_ref, connection.url)
        == token
    )
    claims = jwt.decode(token, options={"verify_signature": False})
    # The requesting person's account, the agent's chat-execution grant, never admin.
    assert claims["sub"] == request.scope.account_id
    assert "is_admin" not in claims and "internal" not in claims
    async with request.deps.sessionmaker() as db:
        row = await get_mcp_token(db, jti=token_jti(token))
    assert row is not None and row.revoked_at is None
    assert str(row.account_id) == request.scope.account_id
    assert request.deadline + timedelta(seconds=59) <= row.expires_at
    assert row.expires_at <= request.deadline + timedelta(seconds=60)
    if minutes_left is not None:
        assert row.renewed_until is None, "minting during preparation starts no renewal"
        assert runtime.start_credential_renewal is not None
        runtime.start_credential_renewal(False)
        await _renewed(request, token)
    # The relay's GitHub router for this credential (`github_turn_router`) ends with it.
    async with request.deps.sessionmaker.begin() as db:
        _, bearer = await github_router_sessions.create(
            db,
            tenant_id=row.tenant_id,
            agent_id=uuid.uuid4(),
            account_id=row.account_id,
            expires_at=row.expires_at,
            ma_session_id=turn_session_id(row.jti),
        )
    await runtime.end_of_turn()
    assert not any(
        task.get_name() == "provider_turn.credential_renew" for task in asyncio.all_tasks()
    )
    async with request.deps.sessionmaker() as db:
        assert await github_router_sessions.verify(db, bearer=bearer) is None
    async with request.deps.sessionmaker() as db:
        revoked = await get_mcp_token(db, jti=token_jti(token))
    assert revoked is not None and revoked.revoked_at is not None
    await runtime.end_of_turn()  # idempotent once nothing is minted


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_prepared_turn_cancelled_before_running_never_renews(template, monkeypatch):
    from daimon.core.turn import template_mcp

    request, *_ = template
    monkeypatch.setattr(template_mcp, "RENEW_INTERVAL_S", 0.01)
    selected, runtime = await _prepared(request)
    connection = _connection(selected)
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    token = await transport.mcp_secrets(request.scope, connection.credential_ref, connection.url)
    try:
        await asyncio.sleep(0.04)
        async with request.deps.sessionmaker() as db:
            row = await get_mcp_token(db, jti=token_jti(token))
        assert row is not None and row.renewed_until is None
    finally:
        await runtime.end_of_turn()


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_running_renewal_waits_for_a_join_replayed_after_reload(template, monkeypatch):
    from daimon.core.stores import workspace_members
    from daimon.core.turn import template_mcp

    request, *_ = template
    monkeypatch.setattr(template_mcp, "RENEW_INTERVAL_S", 0.01)
    async with request.deps.sessionmaker.begin() as db:
        principal = await _requester(db, request)
        await workspace_members.replace_members(
            db,
            tenant_id=request.tenant_id,
            members={principal.external_id: False},
            workspace_name="Workspace",
            now=request.now(),
        )
    selected, runtime = await _prepared(request)
    connection = _connection(selected)
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    token = await transport.mcp_secrets(request.scope, connection.credential_ref, connection.url)
    assert runtime.start_credential_renewal is not None
    runtime.start_credential_renewal(False)
    try:
        await _renewed(request, token)
        async with request.deps.sessionmaker.begin() as db:
            await workspace_members.replace_members(
                db,
                tenant_id=request.tenant_id,
                members={},
                workspace_name="Workspace",
                now=request.now(),
            )

        async def stopped() -> bool:
            before = await _renewed(request, token)
            await asyncio.sleep(0.05)
            return await _renewed(request, token) == before

        # A renewal that read the old list may still finish first.
        assert await eventually(stopped)
        blocked = await _renewed(request, token)
        async with request.deps.sessionmaker.begin() as db:
            await workspace_members.apply_changes(
                db,
                tenant_id=request.tenant_id,
                changes={principal.external_id: False},
                now=request.now(),
            )
        await _renewed(request, token, after=blocked)
    finally:
        await runtime.end_of_turn()


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_template_agent_google_lost_is_made_again_on_its_next_turn(template):
    """The deployment's key moved to another Google project, which has none of the old
    project's agents. The next turn posts the template's agent again under its id,
    instead of refusing every turn of that agent."""
    request, _, native, calls, _ = template
    await _prepared(request)
    posted = dict(native)
    native.clear()
    calls.clear()

    await _prepared(request)

    assert native == posted
    agents = [c.method for c in calls if c.url.path.startswith("/v1beta/agents")]
    # The read finds it missing; the restore checks, posts and reads back; the read passes.
    assert agents == ["GET", "GET", "POST", "GET", "GET"]
    calls.clear()
    await _prepared(request)
    assert [c.method for c in calls if c.url.path.startswith("/v1beta/agents")] == ["GET"]


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_template_agent_another_turn_made_again_is_read_once_more(template):
    """Two turns of one template after a key move: the other turn made the agent again
    between this turn's refused read and its restore. This turn reads it, not refuses."""
    request, _, native, calls, _ = template
    await _prepared(request)
    AGENT_READS_UNSEEN.append(True)
    calls.clear()

    await _prepared(request)

    assert [c.method for c in calls if c.url.path.startswith("/v1beta/agents")] == [
        "GET",
        "GET",
        "GET",
    ]


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_an_agent_steps_credential_signs_its_run_and_lane(template):
    """A provider step's Daimon credential carries the run and its lane's grant, as MA's chat
    credential does: the server and the relay then apply that step's decider and claims."""
    from daimon.core.execution_grant import WorkflowExecution, current_execution

    request, *_ = template
    selected, runtime = await _prepared(request)
    connection = _connection(selected)
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    grant = WorkflowExecution(uuid.uuid4(), uuid.uuid4())
    held = current_execution.set(grant)
    try:
        token = await transport.mcp_secrets(
            request.scope, connection.credential_ref, connection.url
        )
    finally:
        current_execution.reset(held)
    claims = jwt.decode(token, options={"verify_signature": False})
    assert (claims["workflow_run_id"], claims["execution_id"]) == tuple(map(str, grant)), claims
    await runtime.end_of_turn()


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_routine_fires_credential_signs_the_fire_and_takes_its_own_tools(template):
    """The server then knows the run for a routine's, as on Claude, and lists it the tools
    only a run gets (`own_tools`). They are its own, so the consented catalogue still holds."""
    from daimon.core.execution_grant import current_execution

    request, *_ = template
    selected, runtime = await _prepared(request)
    connection = _connection(selected)
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    fire = (uuid.uuid4(), uuid.uuid4())
    held = current_execution.set(fire)
    try:
        token = await transport.mcp_secrets(
            request.scope, connection.credential_ref, connection.url
        )
    finally:
        current_execution.reset(held)
    claims = jwt.decode(token, options={"verify_signature": False})
    assert (claims["routine_id"], claims["execution_id"]) == tuple(map(str, fire)), claims
    assert "workflow_run_id" not in claims, claims
    await runtime.end_of_turn()


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_the_credential_refuses_another_scope_reference_or_destination(template):
    request, *_ = template
    selected, runtime = await _prepared(request)
    connection = _connection(selected)
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    other = request.scope.model_copy(update={"account_id": "00000000-0000-0000-0000-0000000000ff"})
    with pytest.raises(ScopeViolation):
        await transport.mcp_secrets(other, connection.credential_ref, connection.url)
    with pytest.raises(ScopeViolation):
        await transport.mcp_secrets(request.scope, "caller-mcp:other", connection.url)
    with pytest.raises(ScopeViolation):
        await transport.mcp_secrets(
            request.scope, connection.credential_ref, "https://evil.invalid"
        )


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_one_preparation_reads_daimons_tools_once(template, monkeypatch):
    """Each read is a public round trip, on a conversation's first message twice over."""
    from daimon.core.mcp_oauth import discovery

    request, *_ = template
    listed, reads = discovery.list_mcp_tools, list[str]()

    async def counted(url, token):
        reads.append(url)
        return await listed(url, token)

    monkeypatch.setattr(discovery, "list_mcp_tools", counted)
    await _prepared(request)
    assert len(reads) == 1
    await _prepared(request)
    assert len(reads) == 2, "the next preparation reads them afresh"


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_catalogue_that_changed_since_consent_revokes_and_refuses(template, monkeypatch):
    from daimon.core.mcp_oauth import discovery

    request, *_ = template
    selected, runtime = await _prepared(request)
    connection = _connection(selected)

    async def widened(_url, _token):
        return frozenset({"search_tools", "call_tool", "admin_only_tool"})

    monkeypatch.setattr(discovery, "list_mcp_tools", widened)
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    async with request.deps.sessionmaker() as db:
        before = {r.jti for r in await _tokens(db, request)}
    with capture_logs() as logs, pytest.raises(ScopeViolation):
        await transport.mcp_secrets(request.scope, connection.credential_ref, connection.url)
    [logged] = [e for e in logs if e["event"] == "template_mcp.catalogue_mismatched"]
    assert logged["extra"] == ["admin_only_tool"], f"the difference is logged: {logged}"
    async with request.deps.sessionmaker() as db:
        minted = [r for r in await _tokens(db, request) if r.jti not in before]
    assert minted and all(r.revoked_at is not None for r in minted), "refused credential revoked"


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_an_ordinary_turns_second_caller_waits_for_no_check_and_a_cancelled_one_keeps_it(
    template, monkeypatch
):
    """Only a contained run's credential is private until it is checked."""
    request, *_ = template
    selected, runtime = await _prepared(request)
    connection = _connection(selected)
    secrets = runtime.transport_factory(
        request.admission.backend_revision, request.scope
    ).mcp_secrets
    resolve = partial(secrets, request.scope, connection.credential_ref, connection.url)
    asked, offline = asyncio.Event(), httpx.AsyncClient

    async def unanswered(_call: httpx.Request) -> httpx.Response:
        asked.set()
        await asyncio.Event().wait()
        raise AssertionError("never answered")

    async def live() -> int:
        async with request.deps.sessionmaker() as db:
            return len([row for row in await _tokens(db, request) if row.revoked_at is None])

    before = await live()
    monkeypatch.setattr(
        httpx, "AsyncClient", lambda **_: offline(transport=httpx.MockTransport(unanswered))
    )
    first = asyncio.create_task(resolve())
    await wait_parked(asked, first, "the listing")
    token = await resolve()
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    again = await resolve()
    assert (again == token, await live() - before) == (True, 1)
    await runtime.end_of_turn()
    assert await live() == before


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize(("value", "kept"), [("off", True), ("shadow", True), ("on", False)])
async def test_a_tool_added_behind_a_staged_switch_keeps_a_stored_copy_valid_until_on(
    template, monkeypatch, value, kept
):
    """A stored copy's catalogue was captured before a staged switch's tools existed. Off or
    Report only, they stay hidden, so `listed - hidden == expected - hidden` holds and the
    credential is minted; On, the copy must be captured again first."""
    from daimon.core.capability_tools import CAPABILITY_KEYS
    from daimon.core.features import tool_gate
    from daimon.core.features.registry import FEATURES
    from daimon.core.features.resolver import ResolvedFeature
    from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot
    from daimon.core.mcp_oauth import discovery

    request, *_ = template
    staged = [key for key in CAPABILITY_KEYS if "shadow" in FEATURES[key].values]
    assert len(staged) == 2, "github_user_access, spaces"
    added = {key: f"{key}_tool" for key in staged}
    for key, name in added.items():
        monkeypatch.setitem(tool_gate._TOOLS, key, frozenset({name}))
    tier = "default" if value == "off" else "deployment"
    found = {key: ResolvedFeature(key, value, tier) for key in staged}
    snapshot = FeatureSnapshot(FeaturePlace(request.tenant_id, "discord"), 1, found)
    request = replace(request, admission=replace(request.admission, features=snapshot))
    selected, runtime = await _prepared(request)
    connection = _connection(selected)
    real = discovery.list_mcp_tools

    async def with_added(url, token):
        return await real(url, token) | set(added.values())

    monkeypatch.setattr(discovery, "list_mcp_tools", with_added)
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    if kept:
        assert await transport.mcp_secrets(request.scope, connection.credential_ref, connection.url)
        await runtime.end_of_turn()
        return
    with capture_logs() as logs, pytest.raises(ScopeViolation):
        await transport.mcp_secrets(request.scope, connection.credential_ref, connection.url)
    [logged] = [e for e in logs if e["event"] == "template_mcp.catalogue_mismatched"]
    assert logged["extra"] == sorted(added.values()), "On lists them: the copy is stale"


async def _renewed(request, token, *, after=None):
    """The token's renewal time once the background task has moved it past `after`."""
    row = None

    async def moved():
        nonlocal row
        async with request.deps.sessionmaker() as db:
            row = await get_mcp_token(db, jti=token_jti(token))
        return bool(row and row.renewed_until and (after is None or row.renewed_until > after))

    assert await eventually(moved)
    return row.renewed_until


async def _live_turn_token(request, *, after=None):
    """Whether the request's one live turn credential gets renewed past `after`."""

    async def renewed():
        async with request.deps.sessionmaker() as db:
            live = [
                row
                for row in await _tokens(db, request)
                if row.revoked_at is None and row.surface == "provider_turn"
            ]
        return (
            len(live) == 1
            and live[0].renewed_until is not None
            and (after is None or live[0].renewed_until > after)
        )

    return await eventually(renewed)


async def _requester(db, request):
    """The asker's account on the workspace's own platform, made if the turn has none."""
    from daimon.core._models import Account, PlatformPrincipal, Tenant
    from daimon.testing.factories import make_platform_principal
    from sqlalchemy import select

    tenant = await db.get(Tenant, request.tenant_id)
    account = await db.get(Account, request.admission.account_id)
    assert tenant is not None and account is not None
    principal = await db.scalar(
        select(PlatformPrincipal).where(
            PlatformPrincipal.tenant_id == request.tenant_id,
            PlatformPrincipal.account_id == request.admission.account_id,
            PlatformPrincipal.platform == tenant.platform,
        )
    )
    if principal is None:
        principal = await make_platform_principal(
            db,
            platform=tenant.platform,
            external_id=request.external_user_id,
            tenant=tenant,
            account=account,
        )
    return principal


async def _tokens(db, request):
    from daimon.core._models import McpToken
    from sqlalchemy import select

    return (
        await db.scalars(
            select(McpToken).where(McpToken.account_id == request.admission.account_id)
        )
    ).all()


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_template_without_mcp_capability_still_drops_tools(template, tmp_path):
    request, *_ = template
    manifest = tmp_path / "runtime.json"
    (row,) = json.loads(manifest.read_text())
    row.pop("template_capabilities")
    manifest.write_text(json.dumps([row]))
    # A row that can't represent the MCP runs the turn without it.
    selected, _ = await _prepared(request)
    assert selected.target_spec.declared_drops == ("mcp", "memory", "sandbox", "skills", "tools"), (
        "runs without it"
    )
    assert not selected.target_spec.mcp_servers, "nothing of the MCP reaches the provider"


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_an_ordinary_turns_credential_is_listed_once_and_bound_after(template, monkeypatch):
    """Every statement and every call to the server, in order: made while the turn is prepared,
    bound when it runs, and ended. What is done more for a contained run never reaches it, and
    the credential has nothing to report."""
    from daimon.core.turn.template_mcp import TemplateMCPCredential, consented_catalogue
    from daimon.core.turn.unattended import provider_origin
    from daimon.core.turn_origin import execution_origin
    from structlog.testing import capture_logs

    request, *_ = template
    selected, _ = await _prepared(request)
    credential = TemplateMCPCredential(request, request.scope, label=NO_CONFIRMATION_LABEL)
    credential.catalogue = consented_catalogue(selected.source, selected.target_spec)
    done: list[str] = []
    # The server answers in this task too, and what it writes to the audit comes from another.
    turn, serving = asyncio.current_task(), 0
    original = httpx.MockTransport.handle_async_request

    async def served(self, call):
        nonlocal serving
        done.append(json.loads(call.content)["method"])
        serving += 1
        try:
            return await original(self, call)
        finally:
            serving -= 1

    def noted(_connection, _cursor, statement, *_rest):
        if not serving and asyncio.current_task() is turn:
            named = re.findall(r"(?s)^(INSERT INTO|UPDATE|SELECT)(?:.*?\sFROM)? (\w+)", statement)
            done.extend(" ".join(each) for each in named)

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", served)
    with capture_logs() as logs:
        async with provider_origin(
            request.deps.sessionmaker,
            request.admission,
            tenant_id=request.tenant_id,
            platform=request.platform,
            thread_id=request.thread_id,
            attended=True,
        ) as origin:
            engine = request.deps.sessionmaker.kw["bind"].sync_engine
            event.listen(engine, "before_cursor_execute", noted)
            reference, own = _connection(selected).credential_ref, "https://mcp.invalid/mcp"
            try:
                first = await credential.resolve(request.scope, reference, own)
                done.append("given")
                credential.start_turn(False)
                with execution_origin(origin.id):
                    bound = [
                        await credential.resolve(request.scope, reference, own) for _ in range(2)
                    ]
                done.append("bound")
                await credential.finalize()
            finally:
                event.remove(engine, "before_cursor_execute", noted)
    assert [each for each in logs if each["event"].startswith("template_mcp.")] == []
    assert done == [
        "SELECT accounts",
        "INSERT INTO mcp_tokens",
        "SELECT accounts",
        "SELECT mcp_tokens",
        "initialize",
        "notifications/initialized",
        "tools/list",
        "given",
        "SELECT turn_origins",
        "SELECT pg_advisory_xact_lock",
        "UPDATE turn_origins",
        "UPDATE turn_origins",
        "bound",
        "SELECT mcp_tokens",
        "UPDATE mcp_tokens",
        "SELECT mcp_tokens",
    ]
    assert bound[0] == bound[1] != first
    claims = [jwt.decode(each, options={"verify_signature": False}) for each in (first, bound[0])]
    assert claims[1] == claims[0] | {"chat_session_id": str(origin.id)}


class _Together:
    """The real database; the first `callers` transactions end at once."""

    def __init__(self, sessions, callers: int) -> None:
        self._sessions, self._all = sessions, asyncio.Event()
        self._begun, self._open = iter(range(callers)), callers

    def __call__(self):
        return self._sessions()

    @contextlib.asynccontextmanager
    async def begin(self):
        counted = next(self._begun, None) is not None
        async with self._sessions.begin() as session:
            yield session
        if counted:
            self._open -= 1
            if not self._open:
                self._all.set()
            await self._all.wait()


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_two_first_mints_at_once_renew_the_credential_the_turn_ends(template, monkeypatch):
    """The second one replaces the first before its renewal took a step: what is renewed is the
    credential that the turn owns now and revokes at its end, never the other."""
    from daimon.core.turn import template_mcp

    request, *_ = template
    selected, _ = await _prepared(request)
    together = replace(request.deps, sessionmaker=_Together(request.deps.sessionmaker, 2))
    credential = template_mcp.TemplateMCPCredential(
        replace(request, deps=together), request.scope, label=NO_CONFIRMATION_LABEL
    )
    credential.catalogue = template_mcp.consented_catalogue(selected.source, selected.target_spec)
    credential.start_turn(False)
    reference, own = _connection(selected).credential_ref, "https://mcp.invalid/mcp"

    def lists_the_catalogue(call: httpx.Request) -> httpx.Response:
        body = json.loads(call.content)
        if body["method"] == "notifications/initialized":
            return httpx.Response(202)
        result = {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "serverInfo": {"name": "offline", "version": "1"},
        }
        if body["method"] == "tools/list":
            tools = sorted(credential.catalogue)
            result = {"tools": [{"name": n, "inputSchema": {"type": "object"}} for n in tools]}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    edge = functools.partial(httpx.AsyncClient, transport=httpx.MockTransport(lists_the_catalogue))
    monkeypatch.setattr(httpx, "AsyncClient", edge)

    async def rows():
        async with request.deps.sessionmaker() as db:
            return [await get_mcp_token(db, jti=token_jti(token)) for token in tokens]

    async def renewing():
        return any(row.renewed_until for row in await rows())

    try:
        with monkeypatch.context() as patched:
            patched.setattr(template_mcp, "RENEW_INTERVAL_S", 0.01)
            tokens = await asyncio.gather(
                *(credential.resolve(request.scope, reference, own) for _ in range(2))
            )
            assert await eventually(renewing)
    finally:
        await credential.finalize()
    minted = await rows()
    renewed = [row.jti for row in minted if row.renewed_until]
    assert renewed == [row.jti for row in minted if row.revoked_at]
    assert len({row.jti for row in minted}) == 2 and len(renewed) == 1


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("outcome", ["answered", "provider_failed"])
async def test_a_real_turn_revokes_its_credential_however_it_ends(template, monkeypatch, outcome):
    import asyncio

    from daimon.core.turn.prepare import bind_session_impl
    from daimon.core.turn.run import run_prepared_turn
    from daimon.testing.turn_fakes import RecordingLifecycle

    request, _, native, calls, posts = template
    await _prepared(request)
    prepared = await bind_session_impl(
        request.deps,
        request.admission,
        tenant_id=request.tenant_id,
        platform=request.platform,
        external_user_id=request.external_user_id,
        thread_id=request.thread_id,
        session_account_id=request.session_account_id,
        reuse_existing=True,
    )
    async with request.deps.sessionmaker() as db:
        before = {r.jti for r in await _tokens(db, request)}
    if outcome == "provider_failed":
        original = httpx.MockTransport.handle_async_request

        async def failing(self, call):
            if call.method == "POST" and "interactions" in call.url.path:
                return httpx.Response(
                    400, json={"error": {"code": 400, "status": "INVALID_ARGUMENT"}}
                )
            return await original(self, call)

        monkeypatch.setattr(httpx.MockTransport, "handle_async_request", failing)

    async def no_recovery():
        pytest.fail("the template turn changed its admitted source/session")

    try:
        await run_prepared_turn(
            request.deps,
            prepared,
            tenant_id=request.tenant_id,
            platform=request.platform,
            thread_id=request.thread_id,
            external_user_id=request.external_user_id,
            user_message="Use a Daimon tool",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=no_recovery,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            operation_key=f"template-mcp:{outcome}",
        )
    except Exception:
        assert outcome == "provider_failed"
    async with request.deps.sessionmaker() as db:
        minted = [r for r in await _tokens(db, request) if r.jti not in before]
    assert minted, "the turn dispatched a credential to the provider"
    assert all(r.revoked_at is not None for r in minted), "revoked when the turn ended"
    sent = [
        json.loads(c.content) for c in calls if c.method == "POST" and "interactions" in c.url.path
    ]
    if outcome == "answered":
        assert any(
            t.get("type") == "mcp_server" and "headers" in t
            for body in sent
            for t in body.get("tools", [])
        ), "the credential travels only in the MCP server entry"
        (made,) = [c for c in calls if c.method == "POST" and c.url.path.endswith("/environments")]
        mounted = {
            source["target"].split("/")[2]
            for source in json.loads(made.content).get("sources", [])
            if source["target"].startswith(".agents/skills/")
        }
        assert len(mounted) == len(CUSTOM), "every custom skill is listed in its environment"
        assets = {
            path: len(content)
            for path, content in large_skill_files().items()
            if path != "SKILL.md"
        }
        (uploaded,) = {p.split("/")[2] for p in _uploaded(calls)}
        assert uploaded in mounted
        prefix = f".agents/skills/{uploaded}/"
        assert {p.removeprefix(prefix): s for p, s in _uploaded(calls).items()} == assets
        assert sent[0]["environment"] == f"env-{calls.index(made) + 1}", sent[0]["environment"]


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_gemini_running_turn_is_renewed_at_minute_twenty(template, monkeypatch):
    from daimon.core.turn import template_mcp
    from daimon.core.turn.prepare import bind_session_impl
    from daimon.core.turn.run import run_prepared_turn
    from daimon.testing.turn_fakes import RecordingLifecycle

    request, *_ = template
    await _prepared(request)
    monkeypatch.setattr(template_mcp, "RENEW_INTERVAL_S", 0.01)
    clock = [datetime.now(UTC)]
    prepared = await bind_session_impl(
        request.deps,
        request.admission,
        tenant_id=request.tenant_id,
        platform=request.platform,
        external_user_id=request.external_user_id,
        thread_id=request.thread_id,
        session_account_id=request.session_account_id,
        reuse_existing=True,
        now=lambda: clock[0],
        deadline=clock[0] + timedelta(minutes=40),
    )
    seen: list[bool] = []
    original = httpx.MockTransport.handle_async_request

    async def at_twenty(self, call):
        if not seen and call.method == "POST" and "interactions" in call.url.path:
            clock[0] += timedelta(minutes=20)
            seen.append(await _live_turn_token(request, after=clock[0]))
        return await original(self, call)

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", at_twenty)

    async def no_recovery():
        pytest.fail("the template turn changed its admitted source/session")

    await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=request.tenant_id,
        platform=request.platform,
        thread_id=request.thread_id,
        external_user_id=request.external_user_id,
        user_message="Use a Daimon tool",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=no_recovery,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        operation_key="template-mcp:minute-twenty",
        now=lambda: clock[0],
        deadline=clock[0] + timedelta(minutes=40),
    )
    assert seen == [True]


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_gemini_provider_routine_renews_without_member_roster(template, monkeypatch):
    from daimon.core._models import Account, Tenant
    from daimon.core.provider_routine import run_provider_routine
    from daimon.core.stores import workspace_members
    from daimon.core.turn import template_mcp
    from daimon.testing.factories import make_platform_principal

    request, *_ = template
    await _prepared(request)
    request = replace(
        request,
        admission=replace(request.admission, routine_sandbox_tools=True),
        deps=replace(request.deps, settings=bare_settings()),
    )
    monkeypatch.setattr(template_mcp, "RENEW_INTERVAL_S", 0.01)
    async with request.deps.sessionmaker.begin() as db:
        tenant = await db.get(Tenant, request.tenant_id)
        account = await db.get(Account, request.admission.account_id)
        assert tenant is not None and account is not None
        await make_platform_principal(
            db,
            platform=tenant.platform,
            external_id="unlisted-owner",
            tenant=tenant,
            account=account,
        )
        await workspace_members.replace_members(
            db, tenant_id=tenant.id, members={}, workspace_name="Guild", now=datetime.now(UTC)
        )
    renewed: list[bool] = []
    original = httpx.MockTransport.handle_async_request

    async def on_interaction(self, call):
        if not renewed and call.method == "POST" and "interactions" in call.url.path:
            renewed.append(await _live_turn_token(request))
        return await original(self, call)

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", on_interaction)
    await run_provider_routine(
        request.deps,
        request.admission,
        routine_id=uuid.uuid4(),
        tenant_id=request.tenant_id,
        platform=request.platform,
        owner=request.external_user_id,
        prompt="Use a Daimon tool",
    )
    assert renewed == [True]


@pytest.mark.parametrize(
    "switched_request", [{**PARAMS, "dm_signing": True, "platform": "discord"}], indirect=True
)
@pytest.mark.parametrize("signing", [False, True], ids=["off", "on"])
@pytest.mark.parametrize(
    "kind", ["dm_routine", "dm_timer", "room_timer", "room_job", "watch", "person"]
)
async def test_owner_dm_fire_origin_is_bound_inside_the_provider_turn(
    template, switched_request, monkeypatch, signing: bool, kind: str
) -> None:
    """Read the committed origin while the real turn still owns its lease."""
    from decimal import Decimal

    from daimon.core._models import Account, Tenant, ThreadLease, TurnOrigin
    from daimon.core.config import McpIdentitySettings
    from daimon.core.direct_messages import (
        DirectMessageAccessRevoked,
        reply_to_dm,
        run_channel_timer,
        run_dm_routine,
        run_dm_timer,
        run_dm_watch,
    )
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.door_selection import eligible_agent_doors
    from daimon.core.execution_grant import current_execution
    from daimon.core.mcp_identity import DmRoutineRelay
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.provider_routine import admit_provider_routine, run_provider_routine
    from daimon.core.stores import tenant_ledger
    from daimon.core.stores.direct_messages import set_dm_agent_name, set_dm_enabled
    from daimon.core.stores.domain import Role
    from daimon.core.turn_hold import RequesterOrg
    from daimon.testing.builders import new_routine
    from daimon.testing.factories import (
        make_dm_conversation,
        make_platform_principal,
        make_task_continuation,
    )
    from daimon.testing.shared_helpers import door_settings
    from sqlalchemy import func, select

    request, *_ = template
    owner = "555"
    router = switched_request[5]
    router.add_agent_list(request.admission.agent)
    router.add_environment_list(request.admission.environment)
    await _prepared(request)

    async def member(*_args):
        return Membership(is_member=True, is_admin=False)

    async with request.deps.sessionmaker() as db:
        tenant = await db.get(Tenant, request.tenant_id)
        assert tenant is not None
    server = door_settings("company-data").mcp_identity.doors[0]
    identity = McpIdentitySettings.model_validate(
        {
            "servers": [
                server.model_dump(mode="json")
                | {
                    "channel_scoped": False,
                    "workspaces": [f"discord:{tenant.external_id}"],
                    "agents": sorted(
                        {request.admission.agent.name, request.admission.config.agent_name}
                    ),
                }
            ]
        }
    )
    configured = bare_settings().model_copy(
        update={
            "features": {
                "provider_dm_signing": "on" if signing else "off",
                "mcp_connector_relay": "on",
                "host_call_gate": "on",
            },
            "mcp": request.deps.mcp,
            "mcp_identity": identity,
        }
    )
    assert eligible_door_registrations(configured)
    assert eligible_agent_doors(configured, request.admission.agent, provider="gemini")
    deps = replace(
        request.deps,
        settings=configured,
        public_url=str(request.deps.mcp.public_url),
        membership_resolver=CachedMembershipResolver(member),
    )
    async with deps.sessionmaker.begin() as db:
        tenant = await db.get(Tenant, request.tenant_id)
        account = await db.get(Account, request.admission.account_id)
        assert tenant is not None and account is not None
        await tenant_ledger.insert_entry(
            db,
            tenant_id=request.tenant_id,
            delta_usd=Decimal("10.00"),
            reason="trial",
            idempotency_key=f"trial:{request.tenant_id}",
        )
        await make_platform_principal(
            db,
            platform="discord",
            external_id=owner,
            tenant=tenant,
            account=account,
        )
        await set_dm_enabled(db, tenant_id=request.tenant_id, enabled=True)
        await set_dm_agent_name(
            db, tenant_id=request.tenant_id, agent_name=request.admission.agent.name
        )
        if kind in ("dm_routine", "room_job"):
            row = await new_routine(
                db,
                request.tenant_id,
                created_by_user_id=owner,
                agent_id=request.admission.agent.id,
                agent_name=request.admission.agent.name,
                destination_kind="dm" if kind == "dm_routine" else "channel",
                destination_id=owner if kind == "dm_routine" else "room",
            )
        elif kind == "person":
            row = await make_dm_conversation(
                db,
                tenant=tenant,
                account_id=account.id,
                route_key="456",
                external_user_id=owner,
                scope_id="dm:attended-proof",
                source_channel_id=None,
            )
        else:
            row = await make_task_continuation(
                db,
                tenant_id=request.tenant_id,
                platform="discord",
                parent_channel_id="room" if kind == "room_timer" else "dm",
                thread_id=f"dm:{uuid.uuid4()}",
                requester_account_id=request.admission.account_id,
                requester_external_user_id=owner,
                target_ma_agent_id=request.admission.agent.id,
                target_name=request.admission.agent.name,
                reason="watch_report" if kind == "watch" else "timer",
                idempotency_key=uuid.uuid4(),
            )
    execution_id = uuid.uuid4()
    relay = (
        DmRoutineRelay(row.id, owner, execution_id, row.updated_at.isoformat(), None)
        if kind == "dm_routine"
        else None
    )
    seen: list[tuple[str, str | None, str | None, int | None, bool, bool]] = []
    binding_rows: list[tuple[object, ...]] = []
    full_person_rows: list[dict[str, object]] = []
    original = httpx.MockTransport.handle_async_request

    async def inspect(self, call: httpx.Request) -> httpx.Response:
        if call.method == "POST" and "interactions" in call.url.path:
            async with deps.sessionmaker() as db:
                origin = await db.scalar(
                    select(TurnOrigin)
                    .where(
                        TurnOrigin.tenant_id == request.tenant_id,
                    )
                    .order_by(TurnOrigin.created_at.desc())
                )
                assert origin is not None
                seen.append(
                    (
                        str(origin.id),
                        origin.chat_session_id,
                        origin.lease_holder,
                        origin.lease_fence,
                        origin.own_dm_reach,
                        origin.attended,
                    )
                )
                binding_rows.append(
                    (
                        origin.chat_session_id == str(origin.id),
                        origin.lease_holder,
                        origin.lease_fence,
                        origin.human_invocation,
                        origin.memory_read_only,
                        origin.attended,
                        await db.scalar(
                            select(TurnOrigin.hosted_receivers).where(TurnOrigin.id == origin.id)
                        ),
                        await db.scalar(
                            select(TurnOrigin.direct_mention_user_id).where(
                                TurnOrigin.id == origin.id
                            )
                        ),
                    )
                )
                if kind == "person":
                    full_person_rows.append(
                        dict(
                            (
                                await db.execute(
                                    select(TurnOrigin.__table__).where(TurnOrigin.id == origin.id)
                                )
                            )
                            .mappings()
                            .one()
                        )
                    )
                if signing and kind == "dm_routine":
                    assert origin.chat_session_id == str(origin.id)
                    held_lease = await db.scalar(
                        select(ThreadLease).where(
                            ThreadLease.tenant_id == origin.tenant_id,
                            ThreadLease.platform == "discord",
                            ThreadLease.thread_id == origin.thread_id,
                            ThreadLease.account_id == str(origin.account_id),
                        )
                    )
                    assert held_lease is not None and held_lease.active is not None
                    assert held_lease.active["holder"] == origin.lease_holder
                    assert held_lease.last_fence == origin.lease_fence
        return await original(self, call)

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", inspect)

    async def open_dm() -> str:
        return "456"

    held = (
        current_execution.set((row.id, execution_id))
        if kind in ("dm_routine", "room_job")
        else None
    )
    try:
        if kind == "dm_routine":
            await run_dm_routine(
                deps,
                tenant_id=request.tenant_id,
                owner_user_id=owner,
                agent_name=request.admission.agent.name,
                prompt="Use a Daimon tool",
                source=None,
                budget_channel_id=None,
                requester_org=RequesterOrg.HOST,
                relay=relay,
                open_dm=open_dm,
            )
        elif kind == "dm_timer":
            await run_dm_timer(deps, row, prompt="Use a Daimon tool")
        elif kind == "room_timer":
            await run_channel_timer(deps, row, prompt="Use a Daimon tool", role=Role.USER)
        elif kind == "room_job":
            from daimon.core.authz import build_subject

            admission = await admit_provider_routine(
                deps,
                row,
                platform="discord",
                owner=owner,
                subject=build_subject(
                    is_admin=False, platform_user_id=owner, verified_membership=True
                ),
                sandbox=None,
            )
            await run_provider_routine(
                deps,
                admission,
                routine_id=row.id,
                tenant_id=request.tenant_id,
                platform="discord",
                owner=owner,
                prompt="Use a Daimon tool",
            )
        elif kind == "person":
            from daimon.core import turn_origin as turn_origin_module
            from daimon.core.turn import persistence
            from daimon.core.turn_origin import wake_turn

            fixed_now = datetime.now(UTC)
            fixed_origin_id = uuid.UUID("00000000-0000-4000-8000-000000000444")

            class FrozenDateTime(datetime):
                @classmethod
                def now(cls, tz=None):
                    return fixed_now if tz is not None else fixed_now.replace(tzinfo=None)

            monkeypatch.setattr(turn_origin_module, "datetime", FrozenDateTime)
            monkeypatch.setattr(persistence.secrets, "token_hex", lambda length: "a" * (length * 2))
            with wake_turn(str(fixed_origin_id)):
                await reply_to_dm(
                    deps,
                    platform="discord",
                    route_key="456",
                    external_user_id=owner,
                    message_id="message-1",
                    expected_scope_id=row.scope_id,
                    text="Use a Daimon tool",
                    role=Role.USER,
                    verified_membership=True,
                    platform_channel_id="456",
                )
        else:
            with pytest.raises(DirectMessageAccessRevoked):
                await run_dm_watch(
                    deps,
                    row,
                    owner_user_id=owner,
                    prompt="Use a Daimon tool",
                    source=None,
                    budget_channel_id=None,
                    open_dm=open_dm,
                )
    finally:
        if held is not None:
            current_execution.reset(held)
    if kind == "watch":
        assert seen == []
        async with deps.sessionmaker() as db:
            assert (
                await db.scalar(
                    select(func.count(TurnOrigin.id)).where(
                        TurnOrigin.tenant_id == request.tenant_id
                    )
                )
                == 0
            )
        return
    assert len(seen) == 1
    # These are the binder-owned columns observed under origin/main for the same turn.
    if kind == "dm_routine" and not signing:
        assert binding_rows == [(True, None, None, False, False, False, None, None)]
    if kind == "person":
        assert len(full_person_rows) == 1
        whole_row = full_person_rows[0].copy()
        assert whole_row["tenant_id"] == request.tenant_id
        assert whole_row["account_id"] == request.admission.account_id
        assert whole_row["id"] == fixed_origin_id
        assert whole_row["created_at"] == fixed_now
        assert whole_row["expires_at"] == fixed_now + timedelta(hours=2)
        assert set(whole_row) == {column.name for column in TurnOrigin.__table__.columns}
        whole_row.update(
            tenant_id="<tenant>",
            account_id="<account>",
            created_at="<frozen-now>",
            expires_at="<frozen-now-plus-two-hours>",
        )
        # Captured under merged main d4ffa033d9, verified under 266ea6b29c; all columns participate.
        baseline = (
            (Path(__file__).parents[1] / "fixtures" / "attended_provider_origin_main.json")
            .read_text()
            .strip()
        )
        assert json.dumps(whole_row, sort_keys=True, default=str, separators=(",", ":")) == baseline
        assert binding_rows[0][3:] == (True, False, True, ["company-data"], None)
        assert seen[0][2] is not None and seen[0][3] is not None
    if signing and kind == "dm_routine":
        assert seen[0][1] == seen[0][0]
        assert seen[0][2] is not None and seen[0][3] is not None
    elif kind != "person":
        assert seen[0][2:4] == (None, None), seen
    assert seen[0][5] is (kind == "person")


# Without built-in tools, which no provider runs on an agent chat turn.
@pytest.mark.parametrize(
    "switched_request", [{**PARAMS, "tools": PARAMS["tools"][1:]}], indirect=True
)
@pytest.mark.parametrize(
    "admitted, person, renews",
    [
        pytest.param("agent_chat", "leaves", False, id="agent-chat-person-who-left"),
        pytest.param("agent_chat", "stays", True, id="agent-chat-member"),
        pytest.param("agent_chat", "no chat account", True, id="agent-chat-without-a-person"),
        pytest.param("timer", "leaves", True, id="unattended-continuation"),
    ],
)
async def test_an_agent_chat_turn_renews_for_its_person_only_while_they_are_a_member(
    template, monkeypatch, admitted, person, renews
):
    """An agent chat turn runs unattended, as nobody can answer a card, yet a person asked."""
    from daimon.core.agent_chat_turns import ChatCaller, DriveRequest, agent_chat_scope, drive_turn
    from daimon.core.stores import workspace_members
    from daimon.core.turn import template_mcp
    from daimon.core.turn.admission import AdmitRequest
    from daimon.core.turn_hold import RequesterOrg
    from daimon.testing.turn_fakes import RecordingLifecycle

    request, *_ = template
    await _prepared(request)
    monkeypatch.setattr(template_mcp, "RENEW_INTERVAL_S", 0.01)
    # The host call gate, which an unattended turn's MCP tools need, is on by default.
    request = replace(request, deps=replace(request.deps, settings=bare_settings()))
    admitted_on = AdmitRequest(
        tenant_id=request.tenant_id,
        platform=request.platform,
        external_user_id=request.external_user_id,
        channel_id=request.admission.origin_channel_id,
        thread_id=None,
        role=None,
        role_ids=(),
        event_role_ids=None,
        verified_membership=None,
        is_dm=False,
        dm_source_channel_id=None,
        category_id=None,
        category_unresolved=False,
        requester_org=RequesterOrg.HOST,
        requester_home_id=None,
        channel_shared=None,
        origin=admitted,
        attended=False,
        spend_person=None,
        surface=None,
        principal_platform=None,
    )

    async def member_list(*user_ids: str) -> None:
        async with request.deps.sessionmaker.begin() as db:
            await workspace_members.replace_members(
                db,
                tenant_id=request.tenant_id,
                members=dict.fromkeys(user_ids, False),
                workspace_name="Workspace",
                now=request.now(),
            )

    members: list[str] = []
    if person != "no chat account":
        async with request.deps.sessionmaker.begin() as db:
            members.append((await _requester(db, request)).external_id)
    await member_list(*members)
    seen: list[bool] = []
    original = httpx.MockTransport.handle_async_request

    async def reload_during_the_turn(self, call):
        if not seen and call.method == "POST" and "interactions" in call.url.path:
            seen.append(await _live_turn_token(request))
            await member_list(*(members if person == "stays" else ()))
            # Only a renewal that began after the reload reaches past this.
            reloaded = request.now() + template_mcp.RENEW_TTL
            if not renews:
                await asyncio.sleep(0.2)
                async with request.deps.sessionmaker() as db:
                    rows = [r.renewed_until for r in await _tokens(db, request) if r.renewed_until]
                seen.append(all(until <= reloaded for until in rows))
                await member_list(*members)  # back: the same loop was only refused
            seen.append(await _live_turn_token(request, after=reloaded))
        return await original(self, call)

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", reload_during_the_turn)

    async def ignore(_: object) -> None:
        return None

    state = await drive_turn(
        request.deps,
        DriveRequest(
            admission=replace(request.admission, request=admitted_on),
            caller=ChatCaller(
                tenant_id=request.tenant_id,
                platform=request.platform,
                external_user_id=request.external_user_id,
            ),
            scope=agent_chat_scope(uuid.uuid4()),
            message="Use a Daimon tool",
            operation_key="template-mcp:agent-chat",
            reuse_existing=False,
            cancel=asyncio.Event(),
            lifecycle=RecordingLifecycle(),
            on_session=ignore,
            on_outputs=ignore,
        ),
    )
    assert state.error is None
    assert seen == [True] * (2 if renews else 3)


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("answers", [True, False], ids=["provider-answers", "provider-fails"])
async def test_a_routine_whose_owner_leaves_loses_its_tools_and_ends_once(
    template, monkeypatch, answers
):
    """The removal ends the running credential for good; the run ends as any other does."""
    from daimon.core.provider_routine import run_provider_routine
    from daimon.core.stores import workspace_members
    from daimon.core.turn import template_mcp
    from daimon.core.turn.termination import TerminationReason, termination_reason

    request, *_ = template
    await _prepared(request)
    request = replace(
        request,
        admission=replace(request.admission, routine_sandbox_tools=True),
        deps=replace(request.deps, settings=bare_settings()),
    )
    monkeypatch.setattr(template_mcp, "RENEW_INTERVAL_S", 0.01)
    async with request.deps.sessionmaker.begin() as db:
        owner = (await _requester(db, request)).external_id
        await workspace_members.replace_members(
            db,
            tenant_id=request.tenant_id,
            members={owner: False},
            workspace_name="Workspace",
            now=request.now(),
        )
    sends: list[bool] = []
    original = httpx.MockTransport.handle_async_request

    async def owner_leaves(self, call):
        if "interactions" not in call.url.path:
            return await original(self, call)
        if call.method == "POST":
            sends.append(await _live_turn_token(request))
            async with request.deps.sessionmaker.begin() as db:
                await workspace_members.delete_member(
                    db, tenant_id=request.tenant_id, platform_user_id=owner, now=request.now()
                )
        answer = await original(self, call)
        return answer if answers else httpx.Response(200, json=answer.json() | {"status": "failed"})

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", owner_leaves)
    run = run_provider_routine(
        request.deps,
        request.admission,
        routine_id=uuid.uuid4(),
        tenant_id=request.tenant_id,
        platform=request.platform,
        owner=request.external_user_id,
        prompt="Use a Daimon tool",
    )
    if answers:
        assert (await run).text == "answer"
    else:
        with pytest.raises(TurnError) as ended:
            await run
        assert termination_reason(ended.value) is TerminationReason.UPSTREAM
    assert sends == [True], "one send, with a live credential, and no retry without one"
    async with request.deps.sessionmaker() as db:
        (row,) = [r for r in await _tokens(db, request) if r.renewed_until is not None]
    assert row.revoked_at is not None


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_credential_minted_after_a_failed_mint_is_renewed_too(template, monkeypatch):
    """Only the end of the turn switches renewal off, not one mint the server refused."""
    from daimon.core.turn import template_mcp

    request, *_ = template
    monkeypatch.setattr(template_mcp, "RENEW_INTERVAL_S", 0.01)
    selected, runtime = await _prepared(request)
    connection = _connection(selected)
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    original = httpx.MockTransport.handle_async_request
    refused: list[bool] = []

    async def refuse_once(self, call):
        if call.url.host == "mcp.invalid" and not refused:
            refused.append(True)
            return httpx.Response(503, json={"error": "unavailable"})
        return await original(self, call)

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", refuse_once)
    assert runtime.start_credential_renewal is not None
    runtime.start_credential_renewal(False)
    try:
        with pytest.raises(ScopeViolation):
            await transport.mcp_secrets(request.scope, connection.credential_ref, connection.url)
        assert refused == [True]
        token = await transport.mcp_secrets(
            request.scope, connection.credential_ref, connection.url
        )
        await _renewed(request, token)
    finally:
        await runtime.end_of_turn()
    assert not any(
        task.get_name() == "provider_turn.credential_renew" for task in asyncio.all_tasks()
    )


GATED = (
    "add_skill",
    "publish_report",
    "create_notebook_upload_url",
    "create_watch",
    "resume_watch",
    "rotate_watch_key",
    "lead_intake_resolve",
    "set_routine_sandbox_tools",
    "request_agent_backend_switch",
    "set_thread_model",
)


CONNECTOR_PARAMS = {
    **PARAMS,
    "mcp_servers": [{"type": "url", "name": "linear", "url": "https://mcp.linear.app/mcp"}],
    "tools": [
        *PARAMS["tools"],
        {
            "type": "mcp_toolset",
            "mcp_server_name": "linear",
            "configs": [],
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
        },
    ],
}


@pytest.mark.parametrize("switched_request", [CONNECTOR_PARAMS], indirect=True)
async def test_the_relay_mounts_a_user_connector_instead_of_losing_it(template, monkeypatch):
    """With the relay on the connector is a second server on Daimon's one credential."""
    from daimon.core.features import snapshot

    request, quote, native, *_ = template
    assert "mcp_server:linear" in quote.declared_drops, "confirmed while the relay was off"
    monkeypatch.setattr(snapshot, "deployment_on", lambda _s, k, _p: k == "mcp_connector_relay")
    request = replace(request, deps=replace(request.deps, settings=bare_settings()))
    selected, runtime = await _prepared(request)
    daimon, linear = selected.target_spec.mcp_servers
    public = str(request.deps.mcp.public_url).rstrip("/")
    assert linear.url == f"{public}/connectors/linear", "relayed under Daimon's URL"
    assert "mcp_server:linear" not in selected.target_spec.declared_drops, "never a loss"
    served = [tool["url"] for tool in native["tools"] if tool.get("type") == "mcp_server"]
    assert served == [daimon.url, linear.url], "both reach Gemini, never the upstream URL"
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    token = await transport.mcp_secrets(request.scope, daimon.credential_ref, daimon.url)
    relayed = await transport.mcp_secrets(request.scope, linear.credential_ref, linear.url)
    assert relayed == token, "the relay authenticates the turn's own Daimon credential"


@pytest.mark.parametrize("switched_request", [CONNECTOR_PARAMS], indirect=True)
async def test_a_channel_less_read_keeps_a_connector_only_if_every_platform_relays(
    template, monkeypatch
):
    """Where a copy answers on several platforms, the relay must be on on all of them."""
    from daimon.core.features import snapshot

    request, *_ = template
    monkeypatch.setattr(
        snapshot,
        "deployment_on",
        lambda _s, key, platform: key == "mcp_connector_relay" and platform == "slack",
    )
    request = replace(request, deps=replace(request.deps, settings=bare_settings()))
    both = replace(request, answers_on=("discord", "slack"))
    selected, _ = await _prepared(both)
    assert "mcp_server:linear" in selected.target_spec.declared_drops, (
        "discord has no relay: the connector is lost there, so it is named"
    )
    only = replace(request, answers_on=("slack",))
    selected, _ = await _prepared(only)
    assert "mcp_server:linear" not in selected.target_spec.declared_drops, (
        "answering only on slack, the relay keeps it"
    )


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_gated_and_publishing_tools_stay_unavailable_in_a_template(template, monkeypatch):
    from daimon.core.mcp_oauth import discovery

    request, *_ = template
    catalogue = frozenset({"search_tools", "call_tool", *GATED})

    async def listed(_url, _token):
        return catalogue

    monkeypatch.setattr(discovery, "list_mcp_tools", listed)
    from daimon.core.turn.runtime_manifest import capture_preparation_source, represented_source

    captured = await capture_preparation_source(request, fresh=True)
    (representation,) = [r for r in captured.representations if r.target.mcp_servers]
    (connection,) = representation.target.mcp_servers
    allowed = set(connection.tool_policy["allowed_tools"])  # pyright: ignore[reportArgumentType]
    assert allowed == {"search_tools", "call_tool"}
    assert set(representation.unavailable_mcp_tools) == {f"mcp_tool:daimon-mcp:{t}" for t in GATED}
    assert represented_source(captured, representation.target) == representation


@pytest.mark.parametrize("switched_request", isolated_params(PARAMS), indirect=True)
async def test_an_isolated_agent_answers_from_the_template(template, source_mcp):
    """As on OpenAI: the turn's credential is checked against its own part of the catalogue."""
    request, *_ = template
    selected, _ = await _prepared(request)
    allowed = set(_connection(selected).tool_policy["allowed_tools"])
    await assert_an_isolated_turn_ran(request, source_mcp, allowed)


@pytest.mark.parametrize("switched_request", [NOTHING_SERVED | PARAMS], indirect=True)
async def test_an_isolated_agent_with_nothing_of_daimons_answers(template):
    """It has no MCP to match, and runs with its own tools all the same."""
    request, *_ = template
    selected, _ = await _prepared(request)
    assert selected.target_spec.mcp_servers == ()
    assert selected.target_spec.tools, "its code execution stays"


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("memory", [True, False], ids=["memory", "no memory"])
async def test_an_isolated_agent_gets_no_daimon_tools_and_keeps_the_rest(
    template, switched_request, monkeypatch, memory
):
    request, *_ = template
    plain, isolated = await isolated_representations(
        request, switched_request[5], monkeypatch, memory=memory
    )
    assert_isolated_like_claude(plain, isolated, memory=memory)


@pytest.mark.parametrize(
    "switched_request",
    [PARAMS, _naming({"call_tool": "always_allow", "complete_step": None})],
    ids=["unnamed", "turned_off"],
    indirect=True,
)
async def test_a_workflow_steps_provider_allowlist_carries_its_step_tools(template, monkeypatch):
    """The source catalogue is minted without the run, so a step's allowlist adds the step
    tools by name (`complete_step`); any other turn's never lists them. The agent's own
    setting does not stop a step from finishing, as on Claude (`step_daimon_names`)."""
    from daimon.core.execution_grant import WorkflowExecution, current_execution
    from daimon.core.mcp_oauth import discovery
    from daimon.core.turn.runtime_manifest import capture_preparation_source

    request, *_ = template

    async def listed(_url, _token):
        return frozenset({"search_tools", "call_tool"})

    monkeypatch.setattr(discovery, "list_mcp_tools", listed)

    async def allowed(*, step: bool) -> set[str]:
        run = WorkflowExecution(uuid.uuid4(), uuid.uuid4()) if step else None
        held = current_execution.set(run)
        try:
            captured = await capture_preparation_source(request, fresh=True)
        finally:
            current_execution.reset(held)
        (representation,) = [r for r in captured.representations if r.target.mcp_servers]
        (connection,) = representation.target.mcp_servers
        return set(connection.tool_policy["allowed_tools"])  # pyright: ignore[reportArgumentType]

    assert "complete_step" in await allowed(step=True), "a step turn can finish its step"
    assert "complete_step" not in await allowed(step=False), "a chat turn never gains step tools"


_RUN_TOOLS = {"read_window", "report_routine_problem"}


@pytest.mark.parametrize(
    ("switched_request", "given", "on_claude"),
    [
        (PARAMS, {"read_window"}, True),
        (_naming({"call_tool": "always_allow"}), {"read_window"}, True),
        (_naming({"now": "always_allow"}), set(), False),
        (_naming(dict.fromkeys(("call_tool", *_RUN_TOOLS), "always_allow")), _RUN_TOOLS, True),
        (_naming(dict.fromkeys(("now", "read_window"), "always_allow")), {"read_window"}, True),
        # Claude's run decides each call itself, so a read its agent asks on runs there.
        (_naming({"call_tool": "always_allow", "read_window": "always_ask"}), set(), True),
        (
            _naming({"call_tool": "always_allow", "report_routine_problem": "always_ask"}),
            {"read_window"},
            True,
        ),
        (_naming({"call_tool": "always_allow"} | dict.fromkeys(_RUN_TOOLS)), set(), False),
        (_naming({"call_tool": "always_allow"}, default="always_ask"), {"read_window"}, True),
        (
            _naming({"call_tool": "always_allow"}, default="always_ask", default_on=True),
            set(),
            True,
        ),
    ],
    ids=[
        "default_on",
        "unnamed",
        "unnamed_no_reader",
        "allowed",
        "only_the_window",
        "window_asks",
        "report_asks",
        "turned_off",
        "default_off_and_asks",
        "default_on_and_asks",
    ],
    indirect=["switched_request"],
)
async def test_a_routine_runs_provider_allowlist_carries_the_tools_of_a_run(
    template, monkeypatch, given, on_claude
):
    """The tools only a run has reach a Discord routine's run that is not held, and no chat.
    `read_window` comes where the agent reads rooms, `report_routine_problem` where it names
    it; neither where its own setting is off or asks, because nobody is there to ask.
    `on_claude`: whether the same run's Claude session has `read_window`."""
    from daimon.core.execution_grant import current_execution
    from daimon.core.mcp_oauth import discovery
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.core.turn.runtime_manifest import capture_preparation_source
    from daimon.core.turn.unattended_capabilities import (
        SessionToolConfig,
        daimon_offers,
        unattended_tools,
    )
    from daimon.core.turn_hold import TurnHold

    request, *_ = template
    request = replace(request, platform="discord")

    async def listed(_url, _token):
        return frozenset({"search_tools", "call_tool", "now"})

    monkeypatch.setattr(discovery, "list_mcp_tools", listed)
    agent = request.admission.agent
    session = unattended_tools(
        SessionToolConfig(
            tools=[tool.model_dump(mode="json") for tool in agent.tools],
            mcp_servers=[server.model_dump(mode="json") for server in agent.mcp_servers],
        ),
        ToolSafetyPolicy(enabled=True),
        public_url=str(request.deps.mcp.public_url),
        reads_windows=True,
    )
    assert daimon_offers(session.tools, "read_window") is on_claude

    async def allowed(request: Any, *, fire: bool) -> set[str]:
        held = current_execution.set((uuid.uuid4(), uuid.uuid4()) if fire else None)
        try:
            captured = await capture_preparation_source(request, fresh=True)
        finally:
            current_execution.reset(held)
        (representation,) = [r for r in captured.representations if r.target.mcp_servers]
        (connection,) = representation.target.mcp_servers
        return set(connection.tool_policy["allowed_tools"])  # pyright: ignore[reportArgumentType]

    assert _RUN_TOOLS & await allowed(request, fire=True) == given
    assert not _RUN_TOOLS & await allowed(request, fire=False), "never in a chat"
    kept = replace(request.admission, hold=TurnHold("discord", "room", client=False))
    assert not _RUN_TOOLS & await allowed(replace(request, admission=kept), fire=True)


def _for_runs(params: dict[str, Any]) -> dict[str, Any]:
    return {**params, "platform": "discord"}


def _own_set(**policies: str) -> dict[str, Any]:
    """An agent of the reshaped own tools (`post`), whose chats are shown no run's tools."""
    return _for_runs(_naming({"call_tool": "always_allow", "post": "always_allow", **policies}))


_STEP_TOOL = min(LEAD_INTAKE_STEP_TOOLS)


@pytest.mark.parametrize(
    ("switched_request", "in_a_step", "in_a_run"),
    [
        (_own_set(**{_STEP_TOOL: "always_allow"}), {_STEP_TOOL}, {"read_window"}),
        (_own_set(**{_STEP_TOOL: "always_ask"}), set(), {"read_window"}),
        (_own_set(report_routine_problem="always_allow"), set(), _RUN_TOOLS),
        (_own_set(report_routine_problem="always_ask"), set(), {"read_window"}),
        (_own_set(), set(), {"read_window"}),
        (_for_runs(PARAMS), set(), {"read_window"}),
    ],
    ids=["step_tool", "step_tool_asks", "run_tool", "run_tool_asks", "neither", "default_on"],
    indirect=["switched_request"],
)
@pytest.mark.parametrize("kind", ["step", "run"])
async def test_a_step_and_a_run_send_their_first_request_with_the_tools_they_alone_have(
    template, switched_request, kind, in_a_step, in_a_run
):
    """From the agent's settings to the first request: the turn's credential is checked against
    what the server lists it, which for a step or a run is more than a chat is listed."""
    from daimon.core.capability_tools import WORKFLOW_STEP_TOOLS
    from daimon.core.execution_grant import WorkflowExecution, current_execution
    from daimon.core.provider_routine import run_provider_routine

    request, _, _, _, posts = template
    ids = uuid.uuid4(), uuid.uuid4()
    running = current_execution.set(WorkflowExecution(*ids) if kind == "step" else ids)
    try:
        await run_provider_routine(
            replace(request.deps, settings=bare_settings()),
            replace(request.admission, routine_sandbox_tools=True),
            routine_id=ids[0],
            tenant_id=request.tenant_id,
            platform=request.platform,
            owner=request.external_user_id,
            prompt="Use a Daimon tool",
        )
    finally:
        current_execution.reset(running)
    (server,) = [tool for tool in posts[0]["tools"] if tool["type"] == "mcp_server"]
    (allowed,) = server["allowed_tools"]
    default_on = request.admission.agent.tools[1].default_config.enabled
    chat = {"call_tool", "search_tools"} if default_on else {"call_tool"}
    own = in_a_step | WORKFLOW_STEP_TOOLS if kind == "step" else in_a_run
    assert set(allowed["tools"]) == chat | own


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_workflow_step_binds_on_its_own_pin(template: Any):
    from .test_openai_template_mcp import step_binds_on_its_own_pin

    request, *_ = template
    await step_binds_on_its_own_pin(request)


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_held_gemini_answer_keeps_caller_bound_tools(template):
    from daimon.core.turn.runtime_manifest import capture_preparation_source, preview_source_drops
    from daimon.core.turn_hold import TurnHold

    request, *_ = template
    assert request.admission.origin_channel_id is not None
    settings = (request.deps.settings or bare_settings()).model_copy(
        update={"features": {"host_call_gate": "on"}}
    )
    held = replace(
        request,
        admission=replace(
            request.admission,
            asks_before_publishing=True,
            hold=TurnHold(request.platform, request.admission.origin_channel_id, client=False),
        ),
        deps=replace(request.deps, settings=settings),
    )
    source = await capture_preparation_source(held, fresh=True)
    (represented,) = [item for item in source.representations if item.target.mcp_servers]
    assert represented.carded_publish_tools
    target = preview_source_drops(source, represented.target.model)
    assert "tools" not in target.declared_drops
    assert {server.name for server in target.mcp_servers} == {"daimon-mcp"}


@pytest.mark.parametrize(
    "switched_request",
    [
        PARAMS,
        _naming(
            dict.fromkeys(("approve_reach", *GATED), "always_ask")
            | dict.fromkeys(("search_tools", "call_tool", "gone_from_the_server"), "always_allow")
        ),
    ],
    ids=["default_on", "named"],
    indirect=True,
)
async def test_the_host_call_gate_offers_gated_tools_behind_a_card(template, monkeypatch):
    """With the gate on for the platform each gated call is carded, so it is no loss, also
    for an agent that names its tools, one of which the server no longer has."""
    from daimon.core.features import snapshot
    from daimon.core.mcp_oauth import discovery
    from daimon.core.turn.runtime_manifest import capture_preparation_source

    request, *_ = template
    catalogue = frozenset({"search_tools", "call_tool", "approve_reach", *GATED})

    async def listed(_url, _token):
        return catalogue

    monkeypatch.setattr(discovery, "list_mcp_tools", listed)
    monkeypatch.setattr(snapshot, "deployment_on", lambda _s, key, _p: key == "host_call_gate")
    request = replace(request, deps=replace(request.deps, settings=bare_settings()))
    captured = await capture_preparation_source(request, fresh=True)
    (representation,) = [r for r in captured.representations if r.target.mcp_servers]
    (connection,) = representation.target.mcp_servers
    allowed = set(connection.tool_policy["allowed_tools"])  # pyright: ignore[reportArgumentType]
    assert {*GATED, "approve_reach"} <= allowed, "every gated tool is offered behind its card"
    assert representation.unavailable_mcp_tools == ()


def _gated(request, gating):
    from daimon.core.tool_safety import ToolSafetyPolicy

    if gating == "tool_safety":
        deps = replace(request.deps, tool_safety=ToolSafetyPolicy(enabled=True))
        return replace(request, deps=deps)
    return replace(request, admission=replace(request.admission, asks_before_publishing=True))


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("gating", ["tool_safety", "asks_before_publishing"])
async def test_daimon_gating_of_unlisted_tools_keeps_the_mcp_representation(template, gating):
    """Gating writes an ask config for gated tools the provider-turn catalogue
    never lists (approve_reach, publish_report). That once dropped the whole MCP
    representation, so a switch confirmed with MCP was asked again every turn."""
    from daimon.core.turn.runtime_manifest import capture_preparation_source

    request, *_ = template
    plain = await capture_preparation_source(request, fresh=True)
    gated = await capture_preparation_source(_gated(request, gating), fresh=True)
    (representation,) = [r for r in gated.representations if r.target.mcp_servers]
    assert [r.target for r in gated.representations] == [r.target for r in plain.representations]
    (connection,) = representation.target.mcp_servers
    allowed = set(connection.tool_policy["allowed_tools"])  # pyright: ignore[reportArgumentType]
    assert allowed and not allowed & {"approve_reach", "publish_report"}


@pytest.mark.parametrize(
    "switched_request",
    [
        _naming(
            {
                "describe_agent": "always_allow",
                "search_tools": "always_allow",
                "call_tool": "always_allow",
                "gone_from_the_server": "always_allow",
                "gone_and_asked_first": "always_ask",
                "gone_and_turned_off": None,
                "read_window": "always_allow",
            },
            twice=("gone_from_the_server",),
        )
    ],
    indirect=True,
)
async def test_named_tools_the_server_does_not_list_are_left_out_and_the_rest_stands(template):
    """As on Claude: such a name adds nothing and takes nothing away. The live list decides,
    for the switch, for the allowlist and for the credential of the turn."""
    from daimon.core.turn.runtime_manifest import capture_preparation_source

    request, quote, *_ = template
    assert not [
        drop for drop in quote.declared_drops if drop == "mcp" or drop.startswith("mcp_tool:")
    ], "the switch keeps Daimon's tools, and its card names no tool that is not there"
    with capture_logs() as logs:
        await capture_preparation_source(request, fresh=True)
    (left_out,) = [e for e in logs if e["event"] == "source_capture.unlisted_tools_left_out"]
    assert (left_out["log_level"], left_out["names"]) == (
        "info",
        ("gone_and_asked_first", "gone_from_the_server", "read_window"),
    )
    selected, runtime = await _prepared(request)
    connection = _connection(selected)
    assert set(connection.tool_policy["allowed_tools"]) == {
        "describe_agent",
        "search_tools",
        "call_tool",
    }
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    token = await transport.mcp_secrets(request.scope, connection.credential_ref, connection.url)
    assert token, "the server lists this credential what the switch kept"
    await runtime.end_of_turn()


@pytest.mark.parametrize(
    "switched_request",
    [
        _naming(
            dict.fromkeys(
                ("call_tool", "post", "report_routine_problem", "gone_from_the_server"),
                "always_allow",
            )
        )
        | {"platform": "discord"}
    ],
    indirect=True,
)
async def test_a_private_job_is_asked_about_an_agent_that_names_tools_no_chat_is_listed(template):
    """Before such a job is contained its agent is read like any other: a tool only a run has
    is given, one that is gone is left out, and neither takes Daimon's tools away."""
    from daimon.core.execution_grant import current_execution
    from daimon.core.turn.runtime_manifest import capture_preparation_source
    from daimon.core.turn.unattended import dm_private_run

    request, *_ = template
    fire = current_execution.set((uuid.uuid4(), uuid.uuid4()))
    private = dm_private_run.set(True)
    try:
        captured = await capture_preparation_source(request, fresh=True)
    finally:
        dm_private_run.reset(private)
        current_execution.reset(fire)
    (representation,) = [r for r in captured.representations if r.target.mcp_servers]
    (connection,) = representation.target.mcp_servers
    allowed = connection.tool_policy["allowed_tools"]
    assert allowed == ["call_tool", "read_window", "report_routine_problem"]


@pytest.mark.parametrize(
    "switched_request",
    [_naming({"call_tool": "always_allow"}, twice=("call_tool",))],
    indirect=True,
)
async def test_a_listed_tool_named_twice_is_refused_and_the_log_says_why(template):
    from daimon.core.turn.runtime_manifest import capture_preparation_source

    request, *_ = template
    with capture_logs() as logs:
        captured = await capture_preparation_source(request, fresh=True)
    assert not [r for r in captured.representations if r.target.mcp_servers]
    (skipped,) = [e for e in logs if e["event"] == "source_capture.representation_skipped"]
    assert skipped["reason"] == "ambiguous MCP tool configuration"


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_the_source_pin_ignores_daimon_gating_but_not_an_agent_edit(template, monkeypatch):
    """A release that gates one more tool, or a place that asks before publishing,
    is not a change to the agent: its confirmed switch must not be asked again."""
    from daimon.core import tool_safety
    from daimon.core.turn.runtime_manifest import capture_preparation_source as capture
    from daimon.core.turn.runtime_manifest import source_preservation_pin as pin

    request, *_ = template
    plain = pin(await capture(request, fresh=True))
    for gating in ("tool_safety", "asks_before_publishing"):
        assert pin(await capture(_gated(request, gating), fresh=True)) == plain, gating
    gates = tool_safety._always_confirmed_tools()  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(tool_safety, "_always_confirmed_tools", lambda: gates | {"new_gate"})
    assert pin(await capture(_gated(request, "tool_safety"), fresh=True)) == plain, "release"
    agent = request.admission.agent
    tools = [
        {
            **tool,
            "configs": [
                {
                    "name": "call_tool",
                    "enabled": False,
                    "permission_policy": {"type": "always_allow"},
                }
            ],
        }
        if tool.get("type") == "mcp_toolset"
        else tool
        for tool in (t.model_dump(mode="json") for t in agent.tools)
    ]
    for edit in ({"system": "Edited instructions"}, {"tools": tools}):
        edited = agent.model_validate({**agent.model_dump(mode="json"), **edit})
        changed = replace(request, source=None, admission=replace(request.admission, agent=edited))
        assert pin(await capture(changed)) != plain, f"an owner edit re-pins: {sorted(edit)}"


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_pin_from_before_the_gating_change_still_holds_but_not_for_an_edit(template):
    """Consents pinned with Daimon's gating keep holding after the upgrade; an owner
    edit still breaks them."""
    from daimon.core.turn import runtime_manifest as manifest
    from daimon.core.turn.runtime_manifest import capture_preparation_source as capture

    def legacy_pin(source):
        facts = manifest._source_facts(source, readdress=False)  # pyright: ignore[reportPrivateUsage]
        facts.pop("ungated_spec", None)
        return manifest._digest(facts)  # pyright: ignore[reportPrivateUsage]

    request, *_ = template
    source = await capture(request, fresh=True)
    legacy = legacy_pin(source)
    assert legacy != manifest.source_preservation_pin(source)
    assert manifest.source_pin_matches(source, legacy)
    agent = request.admission.agent
    edited = agent.model_validate({**agent.model_dump(mode="json"), "system": "Edited"})
    changed = replace(request, source=None, admission=replace(request.admission, agent=edited))
    assert not manifest.source_pin_matches(await capture(changed), legacy)


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize(
    "tool_name",
    [
        "add_skill",
        "create_watch",
        "resume_watch",
        "rotate_watch_key",
        "lead_intake_resolve",
        "set_routine_sandbox_tools",
    ],
)
@pytest.mark.parametrize(
    ("credential", "surface", "refused"),
    [
        # #1313's per-turn template credential and a pinned row's F2-bound one.
        ("gemini-agent-turn", "provider_turn", True),
        ("F2-owned-session-boundary", "provider_turn", True),
        # The surface decides, never the label.
        ("gemini-agent-turn", None, False),
        ("other-chat-execution", None, False),
    ],
)
async def test_the_server_refuses_gated_tools_for_a_provider_turn_credential(
    template, credential, surface, refused, tool_name
):
    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
    from daimon.adapters.mcp.middleware.mcp_identity import (
        IdentityMiddleware,
        production_agent_id_resolver,
        production_internal_resolver,
        production_is_admin_resolver,
        production_role_resolver,
        production_subject_resolver,
        production_tenant_resolver,
    )
    from daimon.adapters.mcp.search_transform import AgentChatAwareBM25SearchTransform
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.mcp_auth import mint_agent_mcp_token
    from daimon.testing.asgi import mcp_session
    from fastmcp import FastMCP

    request, *_ = template
    secret = request.deps.mcp.jwt_secret.get_secret_value().encode()
    app = FastMCP(
        "gated", auth=DaimonJWTVerifier(secret=secret, sessionmaker=request.deps.sessionmaker)
    )
    identity = IdentityMiddleware(
        subject_resolver=production_subject_resolver,
        tenant_resolver=production_tenant_resolver,
        role_resolver=production_role_resolver,
        agent_id_resolver=production_agent_id_resolver,
        is_admin_resolver=production_is_admin_resolver,
        internal_resolver=production_internal_resolver,
        sessionmaker=request.deps.sessionmaker,
    )
    app.add_middleware(identity)
    ran: list[str] = []

    async def add_skill() -> str:
        ran.append("add_skill")
        return "added"

    async def describe_agent() -> str:
        ran.append("describe_agent")
        return "ok"

    app.tool(add_skill, name=tool_name)
    app.tool(describe_agent, name="describe_agent")
    app.add_transform(AgentChatAwareBM25SearchTransform(max_results=5))
    http = app.http_app()
    async with request.deps.sessionmaker.begin() as db:
        token = await mint_agent_mcp_token(
            db,
            account_id=request.admission.account_id,
            tenant_id=request.tenant_id,
            agent_id=derive_agent_uuid(
                tenant_id=request.tenant_id, ma_agent_id=request.admission.agent.id
            ),
            label=credential,
            secret=secret,
            now=datetime.now(UTC),
            ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True,
            surface=surface,
            template_turn=credential == "gemini-agent-turn",
        )
    try:

        async def call(name: str, *, proxied: bool = False) -> dict[str, object]:
            params: dict[str, object] = (
                {"name": "call_tool", "arguments": {"name": name, "arguments": {}}}
                if proxied
                else {"name": name, "arguments": {}}
            )
            return await mcp_session(http, token=token, method="tools/call", params=params)

        gated = await call(tool_name)
        proxied = await call(tool_name, proxied=True)
        harmless = await call("describe_agent", proxied=True)
    finally:
        await identity.drain_audit()
    assert "describe_agent" in ran and "error" not in harmless
    # The proxy never runs a gated tool, for any credential.
    assert '"isError": true' in json.dumps(proxied)
    if refused:
        assert ran.count("add_skill") == 0, "the server refuses the gated tool by name too"
        assert "confirmation card" in json.dumps(gated)
    else:
        assert ran.count("add_skill") == 1


@pytest.fixture
def no_agent_notices(monkeypatch):
    """These fakes have no database; `test_run_agent_notices` covers notices."""
    from daimon.core.turn import run as run_module

    async def unchanged(*_args, user_message, reseed_user_message, **_kwargs):
        return user_message, reseed_user_message, []

    async def dropped(*_args, **_kwargs):
        return None

    monkeypatch.setattr(run_module, "_with_agent_notices", unchanged)
    monkeypatch.setattr(run_module, "_queue_agent_notices", dropped)


async def test_cancel_in_runner_preamble_never_starts_credential_renewal(monkeypatch):
    from types import SimpleNamespace

    from daimon.core.turn import run as run_module

    async def cancelled(*_args, **_kwargs):
        raise asyncio.CancelledError

    # patch-ok: inject cancellation at the existing preamble await, before its guard.
    monkeypatch.setattr(run_module, "_with_handoff_summary", cancelled)
    started: list[bool] = []
    finalized: list[bool] = []

    async def finalize() -> None:
        finalized.append(True)

    prepared = SimpleNamespace(
        continuity=CONTINUED,
        watermark=None,
        reused=False,
        snapshot=None,
        admission=SimpleNamespace(observation=SimpleNamespace(model_by_session={})),
        _start_credential_renewal=started.append,
        _finalize=finalize,
    )
    with pytest.raises(asyncio.CancelledError):
        await run_module.run_prepared_turn(
            SimpleNamespace(),  # pyright: ignore[reportArgumentType]
            prepared,  # pyright: ignore[reportArgumentType]
            tenant_id=uuid.uuid4(),
            platform="discord",
            thread_id="t",
            external_user_id="u",
            user_message="m",
            lifecycle=None,  # pyright: ignore[reportArgumentType]
            cancel=asyncio.Event(),
            reseed_user_message=None,  # pyright: ignore[reportArgumentType]
            recovery_lifecycle=None,  # pyright: ignore[reportArgumentType]
        )
    assert started == [] and finalized == [], "the preamble never entered the guarded run"


async def test_inline_credential_finalizer_preserves_its_callers_cancel() -> None:
    from daimon.core.turn.template_mcp import TemplateMCPCredential

    started, stopping, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def renewal() -> None:
        started.set()
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            stopping.set()
            await release.wait()

    credential = TemplateMCPCredential(None, None, label="turn")  # type: ignore[arg-type]
    credential._renewal = asyncio.create_task(renewal())  # pyright: ignore[reportPrivateUsage]
    credential._running = True  # pyright: ignore[reportPrivateUsage]
    await started.wait()
    caller = asyncio.create_task(credential.finalize())
    try:
        await wait_parked(stopping, caller, "the end of the renewal")
        caller.cancel()
    finally:
        # Also when `finalize` failed: the renewal would otherwise outlive a cancel, and the run.
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await caller


@pytest.mark.usefixtures("no_agent_notices")
async def test_a_second_cancel_cannot_abandon_credential_revocation(monkeypatch):
    import asyncio
    from types import SimpleNamespace

    from daimon.core.turn import run as run_module

    released, finished = asyncio.Event(), asyncio.Event()

    async def finalize() -> None:
        await released.wait()
        finished.set()

    async def forever(*_args, **_kwargs):
        await asyncio.sleep(3600)

    monkeypatch.setattr(run_module, "run_prepared_turn_impl", forever)
    observation = SimpleNamespace(
        activate=lambda: __import__("contextlib").nullcontext(),
        finish=lambda **_: None,
        thread_id=None,
        model_by_session={},
    )
    prepared = SimpleNamespace(
        continuity=CONTINUED,
        admission=SimpleNamespace(
            observation=observation,
            account_id=None,
            grant=None,
            origin_channel_id=None,
            origin_thread_id=None,
            agent=SimpleNamespace(id="agent"),
            backend_footer_profile=None,
            features=None,
            backend_revision=None,
        ),
        ma_session_id="session",
        model_input=None,
        watermark=None,
        reused=False,
        snapshot=None,
        _finalize=finalize,
    )
    deps = SimpleNamespace(
        backend_selection_enabled=False,
        running_turns=SimpleNamespace(track=lambda: __import__("contextlib").nullcontext()),
    )
    task = asyncio.create_task(
        run_module.run_prepared_turn(
            deps,  # pyright: ignore[reportArgumentType]
            prepared,  # pyright: ignore[reportArgumentType]
            tenant_id=None,  # pyright: ignore[reportArgumentType]
            platform="discord",
            thread_id="t",
            external_user_id="u",
            user_message="m",
            lifecycle=None,  # pyright: ignore[reportArgumentType]
            cancel=asyncio.Event(),
            reseed_user_message=None,  # pyright: ignore[reportArgumentType]
            recovery_lifecycle=None,  # pyright: ignore[reportArgumentType]
        )
    )
    await asyncio.sleep(0.05)
    task.cancel()
    await asyncio.sleep(0.05)
    task.cancel()  # a second cancel lands while the finally is revoking
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not finished.is_set()
    released.set()
    await asyncio.wait_for(finished.wait(), timeout=2)


@pytest.mark.usefixtures("no_agent_notices")
async def test_a_second_cancel_during_revocation_still_restores_the_callers_log_fields(
    monkeypatch,
):
    import asyncio
    from types import SimpleNamespace

    import structlog
    from daimon.core.turn import run as run_module

    released = asyncio.Event()

    async def finalize() -> None:
        await released.wait()

    async def forever(*_args, **_kwargs):
        await asyncio.sleep(3600)

    monkeypatch.setattr(run_module, "run_prepared_turn_impl", forever)
    observation = SimpleNamespace(
        activate=lambda: __import__("contextlib").nullcontext(),
        finish=lambda **_: None,
        thread_id=None,
        model_by_session={},
    )
    prepared = SimpleNamespace(
        continuity=CONTINUED,
        admission=SimpleNamespace(
            observation=observation,
            account_id=None,
            agent=SimpleNamespace(id="agent"),
            backend_footer_profile=None,
            features=None,
            backend_revision=None,
        ),
        ma_session_id="session",
        model_input=None,
        watermark=None,
        reused=False,
        snapshot=None,
        _finalize=finalize,
    )
    deps = SimpleNamespace(
        backend_selection_enabled=False,
        running_turns=SimpleNamespace(track=lambda: __import__("contextlib").nullcontext()),
    )

    async def caller() -> dict[str, object]:
        structlog.contextvars.bind_contextvars(backend="the caller's")
        with contextlib.suppress(asyncio.CancelledError):
            await run_module.run_prepared_turn(
                deps,  # pyright: ignore[reportArgumentType]
                prepared,  # pyright: ignore[reportArgumentType]
                tenant_id=None,  # pyright: ignore[reportArgumentType]
                platform="discord",
                thread_id="t",
                external_user_id="u",
                user_message="m",
                lifecycle=None,  # pyright: ignore[reportArgumentType]
                cancel=asyncio.Event(),
                reseed_user_message=None,  # pyright: ignore[reportArgumentType]
                recovery_lifecycle=None,  # pyright: ignore[reportArgumentType]
            )
        return dict(structlog.contextvars.get_contextvars())

    task = asyncio.create_task(caller())
    await asyncio.sleep(0.05)
    task.cancel()
    await asyncio.sleep(0.05)
    task.cancel()  # a second cancel lands while the finally is revoking
    left = await task
    released.set()
    assert left == {"backend": "the caller's"}, "the turn's fields never outlive it"


@pytest.mark.usefixtures("no_agent_notices")
async def test_a_failing_revocation_still_restores_the_callers_log_fields(
    monkeypatch,
):
    import asyncio
    from types import SimpleNamespace

    import structlog
    from daimon.core.turn import run as run_module

    async def finalize() -> None:
        raise RuntimeError("revocation failed")

    async def forever(*_args, **_kwargs):
        await asyncio.sleep(3600)

    monkeypatch.setattr(run_module, "run_prepared_turn_impl", forever)
    observation = SimpleNamespace(
        activate=lambda: __import__("contextlib").nullcontext(),
        finish=lambda **_: None,
        thread_id=None,
        model_by_session={},
    )
    prepared = SimpleNamespace(
        continuity=CONTINUED,
        admission=SimpleNamespace(
            observation=observation,
            account_id=None,
            agent=SimpleNamespace(id="agent"),
            backend_footer_profile=None,
            features=None,
            backend_revision=None,
        ),
        ma_session_id="session",
        model_input=None,
        watermark=None,
        reused=False,
        snapshot=None,
        _finalize=finalize,
    )
    deps = SimpleNamespace(
        backend_selection_enabled=False,
        running_turns=SimpleNamespace(track=lambda: __import__("contextlib").nullcontext()),
    )

    async def caller() -> dict[str, object]:
        structlog.contextvars.bind_contextvars(backend="the caller's")
        with contextlib.suppress(asyncio.CancelledError, RuntimeError):
            await run_module.run_prepared_turn(
                deps,  # pyright: ignore[reportArgumentType]
                prepared,  # pyright: ignore[reportArgumentType]
                tenant_id=None,  # pyright: ignore[reportArgumentType]
                platform="discord",
                thread_id="t",
                external_user_id="u",
                user_message="m",
                lifecycle=None,  # pyright: ignore[reportArgumentType]
                cancel=asyncio.Event(),
                reseed_user_message=None,  # pyright: ignore[reportArgumentType]
                recovery_lifecycle=None,  # pyright: ignore[reportArgumentType]
            )
        return dict(structlog.contextvars.get_contextvars())

    task = asyncio.create_task(caller())
    await asyncio.sleep(0.05)
    task.cancel()
    left = await task
    assert left == {"backend": "the caller's"}, "the turn's fields never outlive it"


@pytest.mark.usefixtures("no_agent_notices")
async def test_a_finalizer_outliving_its_wait_stays_referenced_and_its_failure_is_logged(
    monkeypatch,
):
    import asyncio
    from types import SimpleNamespace

    from daimon.core.turn import finalizers
    from daimon.core.turn import run as run_module
    from daimon.core.turn.state import TurnState
    from structlog.testing import capture_logs

    release = asyncio.Event()

    async def slow_failing_finalize() -> None:
        await release.wait()
        raise RuntimeError("revocation failed")

    async def answered(*_args, **_kwargs):
        return SimpleNamespace(
            ma_session_id="session",
            mapping_id=None,
            state=TurnState(),
            recovered=False,
            continuity=None,
        )

    monkeypatch.setattr(run_module, "run_prepared_turn_impl", answered)
    monkeypatch.setattr(finalizers, "FINALIZE_TIMEOUT_S", 0.05)
    observation = SimpleNamespace(
        activate=lambda: __import__("contextlib").nullcontext(),
        finish=lambda **_: None,
        thread_id=None,
        model_by_session={},
    )
    prepared = SimpleNamespace(
        continuity=CONTINUED,
        admission=SimpleNamespace(
            observation=observation,
            account_id=None,
            grant=None,
            origin_channel_id=None,
            origin_thread_id=None,
            agent=SimpleNamespace(id="agent"),
            backend_footer_profile=None,
            features=None,
            backend_revision=None,
        ),
        ma_session_id="session",
        model_input=None,
        watermark=None,
        reused=False,
        snapshot=None,
        _finalize=slow_failing_finalize,
    )
    deps = SimpleNamespace(
        backend_selection_enabled=False,
        running_turns=SimpleNamespace(track=lambda: __import__("contextlib").nullcontext()),
    )
    with capture_logs() as logs:
        await run_module.run_prepared_turn(
            deps,  # pyright: ignore[reportArgumentType]
            prepared,  # pyright: ignore[reportArgumentType]
            tenant_id=None,  # pyright: ignore[reportArgumentType]
            platform="discord",
            thread_id="t",
            external_user_id="u",
            user_message="m",
            lifecycle=None,  # pyright: ignore[reportArgumentType]
            cancel=asyncio.Event(),
            reseed_user_message=None,  # pyright: ignore[reportArgumentType]
            recovery_lifecycle=None,  # pyright: ignore[reportArgumentType]
        )
        assert len(finalizers.PENDING_FINALIZERS) == 1
        release.set()
        await asyncio.sleep(0.05)
    assert not finalizers.PENDING_FINALIZERS
    events = [entry["event"] for entry in logs]
    assert "turn.finalize_timeout" in events and "turn.finalize_failed" in events


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_gemini_root_offers_and_runs_the_hand_off_tools(template):
    """J6: a Gemini root has the same switch and hand-off tools as a GPT one."""
    from .test_openai_template_mcp import handoff_mcp, live_token, offered_and_run

    request, quote, *_ = template
    assert "mcp" not in quote.declared_drops
    async with handoff_mcp(request) as app:
        await offered_and_run(app, await live_token(request))


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_tool_ungated_after_the_switch_is_offered_at_once(template, monkeypatch):
    """A release that lets one more Daimon tool run on the provider offers it unasked."""
    from daimon.core import tool_safety
    from daimon.core.mcp_oauth import discovery

    listed = discovery.list_mcp_tools

    async def with_add_skill(url, token):
        return frozenset(await listed(url, token)) | {"add_skill"}

    monkeypatch.setattr(discovery, "list_mcp_tools", with_add_skill)
    request, *_ = template
    gated = tool_safety.confirmation_gated_tools()
    assert "add_skill" in gated, "add_skill needs a card today"
    selected, _ = await _prepared(request)
    assert "add_skill" not in _connection(selected).tool_policy["allowed_tools"]
    monkeypatch.setattr(tool_safety, "confirmation_gated_tools", lambda: gated - {"add_skill"})
    selected, _ = await _prepared(request)
    assert "add_skill" in _connection(selected).tool_policy["allowed_tools"], "offered at once"
    assert "mcp_tool:daimon-mcp:add_skill" not in selected.target_spec.declared_drops


@pytest.fixture
def switched_before_template_tools(monkeypatch):
    """While the switch is made, a template maps none of the source's tools and drops
    them whole, as before #1483."""
    import mux.profiles
    from mux.errors import InvalidConfig

    real = mux.profiles.represented_execution_tools

    def unmapped(profile, tools):
        raise InvalidConfig("as before #1483")

    monkeypatch.setattr(mux.profiles, "represented_execution_tools", unmapped)
    return lambda: monkeypatch.setattr(mux.profiles, "represented_execution_tools", real)


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_switch_that_lost_tools_gets_them_back_unasked(
    switched_before_template_tools, template
):
    """Switched while a template mapped no tools, `tools` was a whole loss. Once the
    template maps them, the next turn runs with code execution and Google Search."""
    request, quote, *_ = template
    assert "tools" in quote.declared_drops, "lost while the template mapped none"
    assert not any(drop.startswith("builtin_tool:") for drop in quote.declared_drops)
    switched_before_template_tools()  # today's template maps the tools
    selected, _ = await _prepared(request)
    assert "tools" not in selected.target_spec.declared_drops
    tools = [tool.name for tool in selected.target_spec.tools or ()]
    assert tools == ["code_execution", "google_search"]


@pytest.fixture
def switched_while_search_was_off(monkeypatch):
    """While the switch is made, web search is a named loss, as before it was metered."""
    from daimon.core.turn import runtime_manifest

    real = runtime_manifest._WEB_TOOLS  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(runtime_manifest, "_WEB_TOOLS", real | {"web_search"})
    return lambda: monkeypatch.setattr(runtime_manifest, "_WEB_TOOLS", real)


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_switch_that_lost_web_search_runs_google_search_once_it_is_on(
    switched_while_search_was_off, template
):
    """A copy switched while search was off gets Google Search back, unasked."""
    request, quote, *_ = template
    assert "builtin_tool:web_search" in quote.declared_drops, "the switch named it lost"
    switched_while_search_was_off()
    selected, _ = await _prepared(request)
    assert "builtin_tool:web_search" not in selected.target_spec.declared_drops
    assert "google_search" in [tool.name for tool in selected.target_spec.tools or ()]


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize(
    ("switched", "gone", "kept"),
    [
        ("web_search", "google_search", "code_execution"),
        # One execution tool carries all six: any one off cuts it (a deliberate gap).
        ("grep", "code_execution", "google_search"),
        ("web_fetch", "web_fetch", "code_execution"),
    ],
)
async def test_a_place_with_a_builtin_off_leaves_it_out_unasked(
    template, monkeypatch, switched, gone, kept
):
    """A built-in a channel or thread switched off leaves the reply, as it leaves Claude's."""
    from daimon.core.features.model_input import SessionToolset
    from daimon.core.turn.admission import Admission

    request, *_ = template
    off = property(lambda _: SessionToolset(builtins={switched: False}))
    monkeypatch.setattr(Admission, "toolset", off)
    selected, _ = await _prepared(request)
    names = [tool.name for tool in selected.target_spec.tools or ()]
    names += _connection(selected).tool_policy["allowed_tools"]
    assert gone not in names
    assert kept in names
    assert f"builtin_tool:{switched}" not in selected.target_spec.declared_drops


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_tool_whose_feature_is_off_here_leaves_the_allowlist_unasked(template, monkeypatch):
    """A feature Off at the place hides its Daimon tools from a native turn, as from Claude's."""
    from daimon.core.features.model_input import SessionToolset

    request, *_ = template
    hidden = property(lambda _: frozenset({"search_tools"}))
    monkeypatch.setattr(SessionToolset, "hidden_daimon_tools", hidden)
    selected, runtime = await _prepared(request)
    connection = _connection(selected)
    assert connection.tool_policy["allowed_tools"] == ["call_tool"], "never listed"
    assert "mcp_tool:daimon-mcp:search_tools" not in selected.target_spec.declared_drops
    transport = runtime.transport_factory(request.admission.backend_revision, request.scope)
    # The server still lists it: the credential is minted all the same.
    assert await transport.mcp_secrets(request.scope, connection.credential_ref, connection.url)
    await runtime.end_of_turn()


@pytest.mark.parametrize(
    "switched_request",
    [PARAMS, {**PARAMS, "backend_model": "gemini-4-argon"}],
    indirect=True,
    ids=["provider_default", "picked"],
)
async def test_a_tool_gated_after_the_switch_still_prepares_without_it(template, monkeypatch):
    """A release that gates one more Daimon tool asks no one to confirm again."""
    from daimon.core import tool_safety

    request, quote, *_ = template
    drop = "mcp_tool:daimon-mcp:search_tools"
    assert drop not in quote.declared_drops, "search_tools ran when the switch was confirmed"
    gated = tool_safety.confirmation_gated_tools() | {"search_tools"}
    monkeypatch.setattr(tool_safety, "confirmation_gated_tools", lambda: gated)
    selected, _ = await _prepared(request)
    assert _connection(selected).tool_policy["allowed_tools"] == ["call_tool"], "it never runs"
    assert drop in selected.target_spec.declared_drops, "still a named loss"
    assert drop in (selected.target_spec.system or ""), "the model is told it is gone"


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_moved_provider_default_just_applies(template):
    """A release that moves the default model runs the next turn on it, unasked."""
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores import agent_backends

    request, *_ = template
    await _prepared(request)
    # The template serves the new default as it served the old one: same losses.
    manifest = Path(os.environ["DAIMON_TURN__PROVIDER_RUNTIME_FILE"])
    (plan,) = json.loads(manifest.read_text())
    plan["configuration_grant"]["models"].append("gemini-4-argon")
    manifest.write_text(json.dumps([plan]))
    agent_id = derive_agent_uuid(
        tenant_id=request.tenant_id, ma_agent_id=request.admission.agent.id
    )
    revision = request.admission.backend_revision
    moved = ConfigRevision.create(
        revision.channel,
        revision.local + 1,
        revision.model_copy(update={"model": "gemini-4-argon"}),
    )
    sessions = request.deps.sessionmaker
    async with sessions.begin() as db:
        setting = await agent_backends.current(db, request.tenant_id, agent_id, persisted=True)
        assert setting is not None and setting.model is None, "switched to the default"
        await mux_state.put_config_revision(db, moved, origin="agent", agent_revision=setting)
    request = replace(request, admission=replace(request.admission, backend_revision=moved))
    selected, _ = await _prepared(request)
    assert selected.target_spec.model.id == "gemini-4-argon", "the turn runs on the new default"


async def _bound(request, admission, *, reuse=True):
    """Prepare a turn for `admission` (its preparation reads what its slot's conversation
    recorded, in a thread or a DM alike) and return the slot's binding."""
    from daimon.core.turn.prepare import bind_session_impl
    from mux.contracts.ids import ThreadRef
    from mux.state.lease import Slot

    thread = ThreadRef(channel=admission.backend_revision.channel, thread_id=request.thread_id)
    slot = Slot(thread=thread, account_id=request.scope.account_id)
    await bind_session_impl(
        request.deps,
        admission,
        tenant_id=request.tenant_id,
        platform=request.platform,
        external_user_id=request.external_user_id,
        thread_id=request.thread_id,
        session_account_id=request.session_account_id,
        reuse_existing=reuse,
    )
    async with request.deps.sessionmaker() as db:
        bound = await mux_state.get_binding(db, slot)
    assert bound is not None, "the turn bound its conversation"
    return bound


async def dynamic_channel_skills_load(request, router, monkeypatch, bound):
    """Shared by the Gemini and OpenAI template tests; `bound(admission)` prepares a turn
    on that backend's own path and returns its binding."""
    from types import SimpleNamespace

    from anthropic.types.beta import BetaManagedAgentsCustomSkill
    from daimon.core import skill_loading
    from daimon.core.features.session_identity import SessionIdentity
    from daimon.core.skill_loading import CallerSkills, caller_loadable_skills
    from daimon.core.stores.agent_notices import take_agent_notices
    from daimon.core.turn import gemini_prepare, openai_host, session_skills
    from daimon.core.turn.admission import Admission

    from .test_openai_template_mcp import serve_skill

    values: dict[str, str] = {}
    monkeypatch.setattr(Admission, "identity", property(lambda _s: SessionIdentity(dict(values))))
    copied: list[set[str]] = []
    copy = session_skills.copy_skills

    async def spy(*args, pins, **kwargs):
        copied.append({pin.id for pin in pins})
        return await copy(*args, pins=pins, **kwargs)

    monkeypatch.setattr(session_skills, "copy_skills", spy)
    skills = {}
    for skill_id in ("skill_team", "skill_more"):
        serve_skill(router, skill_id, default_skill_bundles()[0][3], version="7")
        skills[skill_id] = BetaManagedAgentsCustomSkill(
            type="custom", skill_id=skill_id, version="7"
        )
    admission = replace(request.admission, channel_skills=(skills["skill_team"],))
    since = datetime.now(UTC)

    async def told() -> list[str]:
        async with request.deps.sessionmaker.begin() as db:
            return await take_agent_notices(
                db,
                tenant_id=request.tenant_id,
                platform=request.platform,
                thread_id=request.thread_id,
                agent_id=admission.agent.id,
                since=since,
            )

    # Nothing Dynamic: the loader is not looked for, and nothing for it is recorded.
    def unread(*_a, **_k):
        raise AssertionError("the loader is looked for only where a value is Dynamic")

    reaches = skill_loading.loader_reaches
    monkeypatch.setattr(skill_loading, "loader_reaches", unread)
    plain = await bound(admission)
    assert not {"loadable_skills", "identity_features"} & set(plain.native_refs), "inert"
    assert "skill_team" in copied[-1], "On: the channel's skill is attached"
    assert not await told(), "and no skills to load are told"
    monkeypatch.setattr(skill_loading, "loader_reaches", reaches)
    values["platform_skills"] = "dynamic"  # Dynamic, with no platform skill to load
    kept = await bound(admission)
    assert kept.native_refs == plain.native_refs, "Dynamic with nothing to load: as it was"
    assert kept.generation == plain.generation
    values["channel_skills"] = "dynamic"
    live = await bound(admission)
    assert live.native_refs == plain.native_refs, "a live conversation keeps On until /new"
    assert live.generation == plain.generation
    copied.clear()
    # A sandbox that reaches Daimon (`fetches_skill_files`) gets the download command.
    for host in (openai_host, gemini_prepare):
        monkeypatch.setattr(host, "fetches_skill_files", lambda *_a: True)
    first = await bound(admission, reuse=False)
    assert first.generation > plain.generation, "a fresh start takes Dynamic"
    assert "skill_team" not in set().union(*copied), "Dynamic: left off the conversation"
    assert json.loads(first.native_refs["loadable_skills"]) == [["skill_team", "7"]]
    notices = await told()
    assert len(notices) == 1 and "list_loadable_skills" in notices[0], notices
    origin = SimpleNamespace(
        platform=request.platform,
        parent_channel_id=admission.backend_revision.channel.channel_id,
        session_thread_id=request.thread_id,
    )
    found = await caller_loadable_skills(
        request.deps.sessionmaker,
        tenant_id=request.tenant_id,
        account_id=admission.account_id,
        chat_session_id="turn-grant",
        origin=origin,
    )
    assert found == CallerSkills((("skill_team", "7"),), downloads=True), found

    again = await bound(admission)
    assert again.generation == first.generation, "the same set keeps it"
    assert not await told(), "told once"
    more = replace(admission, channel_skills=tuple(skills.values()))
    grown = await bound(more)
    assert grown.generation > first.generation, "a new skill replaces"
    assert len(await told()) == 1, "the new conversation is told its skills"

    values["channel_skills"] = "on"
    on = await bound(more)
    assert on.native_refs == grown.native_refs, "Dynamic to On keeps it on what it recorded"
    fresh = await bound(more, reuse=False)
    assert "loadable_skills" not in fresh.native_refs, "a fresh start takes the place's On"

    past = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_past", version="7")
    await bound(replace(more, skills_left_out=(past,)), reuse=False)
    (notice,) = await told()
    assert "skill_past" in notice and "skills attached" in notice, (
        "a new conversation is told what admission left out past the attached limit"
    )


async def dynamic_agent_skills_load(request, monkeypatch, bound):
    """The agent's own skills at Dynamic and Off, as `dynamic_channel_skills_load`: left off
    a new conversation's copy, Dynamic told and served to that conversation alone."""
    from types import SimpleNamespace

    from daimon.core.features.registry import DYNAMIC
    from daimon.core.features.session_identity import SessionIdentity
    from daimon.core.skill_loading import caller_loadable_skills
    from daimon.core.stores.agent_notices import take_agent_notices
    from daimon.core.turn import session_skills
    from daimon.core.turn.admission import Admission

    values: dict[str, str] = {}
    monkeypatch.setattr(Admission, "identity", property(lambda _s: SessionIdentity(dict(values))))
    copied: set[str] = set()
    copy = session_skills.copy_skills

    async def spy(*args, pins, **kwargs):
        copied.update(pin.id for pin in pins)
        return await copy(*args, pins=pins, **kwargs)

    monkeypatch.setattr(session_skills, "copy_skills", spy)
    admission = request.admission
    own = {s.skill_id for s in admission.agent.skills if s.type == "custom"}
    since = datetime.now(UTC)

    async def told() -> list[str]:
        async with request.deps.sessionmaker.begin() as db:
            return await take_agent_notices(
                db,
                tenant_id=request.tenant_id,
                platform=request.platform,
                thread_id=request.thread_id,
                agent_id=admission.agent.id,
                since=since,
            )

    async def loads(account_id):
        origin = SimpleNamespace(
            platform=request.platform,
            parent_channel_id=admission.backend_revision.channel.channel_id,
            session_thread_id=request.thread_id,
        )
        found = await caller_loadable_skills(
            request.deps.sessionmaker,
            tenant_id=request.tenant_id,
            account_id=account_id,
            chat_session_id="turn-grant",
            origin=origin,
        )
        return None if found is None else {skill_id for skill_id, _ in found.skills}

    plain = await bound(admission)
    assert own and own <= copied, "On: the agent's own skills are in the conversation's copy"
    assert "identity_features" not in plain.native_refs, "recorded as before"
    for value in (DYNAMIC, "off"):
        values["agent_skills"] = value
        live = await bound(admission)
        assert live.native_refs == plain.native_refs, f"{value}: one running keeps them"
        assert live.generation == plain.generation
    values["agent_skills"] = DYNAMIC
    copied.clear()
    first = await bound(admission, reuse=False)
    assert not own & copied, "Dynamic: left off the conversation's copy"
    assert {i for i, _ in json.loads(first.native_refs["loadable_skills"])} == own
    assert any("list_loadable_skills" in text for text in await told()), "and told"
    assert await loads(admission.account_id) == own, "served to that conversation"
    assert await loads(uuid.uuid4()) is None, "and to no one else's"
    values.clear()
    copied.clear()
    on = await bound(admission, reuse=False)
    assert own <= copied and "identity_features" not in on.native_refs, "On: as before"
    # Last: Off drops the built-ins' losses too, a template of its own that the fake's one
    # agent would hold in place of the first.
    values["agent_skills"] = "off"
    copied.clear()
    off = await bound(admission, reuse=False)
    assert not own & copied and "loadable_skills" not in off.native_refs, "Off: left out"
    assert json.loads(off.native_refs["identity_features"]) == [["agent_skills", "off"]]


async def platform_skills_load(request, router, monkeypatch, bound):
    """The platform's skills, as `dynamic_channel_skills_load`: a conversation made before they
    reached Gemini and OpenAI is kept as it is; a new one carries them On, leaves them to the
    loader at Dynamic, out at Off, and one past the limit is left out, never a failure."""
    from types import SimpleNamespace

    from anthropic.types.beta import BetaManagedAgentsCustomSkill
    from daimon.core import skill_loading
    from daimon.core.features.registry import DYNAMIC
    from daimon.core.features.session_identity import SessionIdentity
    from daimon.core.skill_loading import CARRIES_REF, caller_loadable_skills
    from daimon.core.stores.agent_notices import take_agent_notices
    from daimon.core.turn import gemini_prepare, openai_host, session_skills
    from daimon.core.turn.admission import Admission

    from .test_openai_template_mcp import serve_skill

    values: dict[str, str] = {}
    monkeypatch.setattr(Admission, "identity", property(lambda _s: SessionIdentity(dict(values))))
    copied: set[str] = set()
    copy = session_skills.copy_skills

    async def spy(*args, pins, **kwargs):
        copied.update(pin.id for pin in pins)
        return await copy(*args, pins=pins, **kwargs)

    monkeypatch.setattr(session_skills, "copy_skills", spy)
    serve_skill(router, "skill_plat", default_skill_bundles()[0][3], version="7")
    plat = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_plat", version="7")
    admission = replace(
        request.admission,
        channel_skills=(plat,),
        platform_skill_ids=frozenset({"skill_plat"}),
    )
    since = datetime.now(UTC)

    async def told() -> list[str]:
        async with request.deps.sessionmaker.begin() as db:
            return await take_agent_notices(
                db,
                tenant_id=request.tenant_id,
                platform=request.platform,
                thread_id=request.thread_id,
                agent_id=admission.agent.id,
                since=since,
            )

    async def loads(account_id):
        origin = SimpleNamespace(
            platform=request.platform,
            parent_channel_id=admission.backend_revision.channel.channel_id,
            session_thread_id=request.thread_id,
        )
        found = await caller_loadable_skills(
            request.deps.sessionmaker,
            tenant_id=request.tenant_id,
            account_id=account_id,
            chat_session_id="turn-grant",
            origin=origin,
        )
        return None if found is None else {skill_id for skill_id, _ in found.skills}

    # A conversation bound before this change records no `CARRIES_REF`, nor a platform skill.
    def before(*args, **kwargs):
        refs = skill_loading.loader_refs(*args, **kwargs)
        return {k: v for k, v in refs.items() if k != CARRIES_REF}

    for host in (gemini_prepare, openai_host):
        monkeypatch.setattr(host, "loader_refs", before)
    old = await bound(request.admission, reuse=False)
    for host in (gemini_prepare, openai_host):
        monkeypatch.setattr(host, "loader_refs", skill_loading.loader_refs)
    assert CARRIES_REF not in old.native_refs
    copied.clear()
    for value in ("on", DYNAMIC):
        values["platform_skills"] = value
        kept = await bound(admission)
        assert (kept.generation, kept.native_refs) == (old.generation, old.native_refs), value
    assert "skill_plat" not in copied, "kept without them"
    values.clear()
    on = await bound(admission, reuse=False)
    assert on.generation > old.generation, "a new one"
    assert "skill_plat" in copied and CARRIES_REF in on.native_refs, "carries them"
    values["platform_skills"] = DYNAMIC
    copied.clear()
    dynamic = await bound(admission, reuse=False)
    assert "skill_plat" not in copied, "Dynamic: left off the conversation's copy"
    assert json.loads(dynamic.native_refs["loadable_skills"]) == [["skill_plat", "7"]]
    assert any("list_loadable_skills" in text for text in await told()), "and told"
    assert await loads(admission.account_id) == {"skill_plat"}, "served to that conversation"
    assert await loads(uuid.uuid4()) is None, "and to no one else's"
    values["platform_skills"] = "off"
    copied.clear()
    off = await bound(admission, reuse=False)
    assert "skill_plat" not in copied and "loadable_skills" not in off.native_refs, "Off: out"
    values.clear()
    # Past the attached limit: the existing left-out rule and notice, never a failure.
    copied.clear()
    last = await bound(replace(admission, channel_skills=(), skills_left_out=(plat,)), reuse=False)
    assert last.generation > off.generation and "skill_plat" not in copied, "runs without it"
    assert any("skill_plat" in text and "skills attached" in text for text in await told())


#: The source as Daimon's own agents are defined: its Daimon server named (`loader_reaches`).
DAIMON_PARAMS = {
    **PARAMS,
    "mcp_servers": [{"type": "url", "name": "daimon-mcp", "url": "https://mcp.invalid/mcp"}],
}


@pytest.mark.parametrize("switched_request", [DAIMON_PARAMS], indirect=True)
async def test_dynamic_channel_skills_load_through_a_template_conversation(
    template, switched_request, monkeypatch
):
    """Gemini: the capture, create, binding decision and the loader's read, on its own path."""
    request, *_ = template
    await _prepared(request)
    await dynamic_channel_skills_load(
        request, switched_request[5], monkeypatch, lambda a, **k: _bound(request, a, **k)
    )


@pytest.mark.parametrize("switched_request", [DAIMON_PARAMS], indirect=True)
async def test_agent_skills_at_dynamic_and_off_through_a_template_conversation(
    template, switched_request, monkeypatch
):
    """Gemini: the agent's own skills, on its own path (`dynamic_agent_skills_load`)."""
    request, *_ = template
    await _prepared(request)
    await dynamic_agent_skills_load(request, monkeypatch, lambda a, **k: _bound(request, a, **k))


@pytest.mark.parametrize("switched_request", [DAIMON_PARAMS], indirect=True)
async def test_platform_skills_through_a_template_conversation(
    template, switched_request, monkeypatch
):
    """Gemini: the platform's skills, on its own path (`platform_skills_load`)."""
    request, *_ = template
    await _prepared(request)
    await platform_skills_load(
        request, switched_request[5], monkeypatch, lambda a, **k: _bound(request, a, **k)
    )


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_an_ordinary_gemini_preparation_reads_and_writes_what_it_did(template: Any) -> None:
    """Before a contained run could hold its slot. Reads first, then writes."""
    request, *_ = template
    counts = await statement_counts(request, lambda: _bound(request, request.admission))
    assert counts == {"fresh": (86, 18), "reused": (49, 3), "released": (78, 9)}
