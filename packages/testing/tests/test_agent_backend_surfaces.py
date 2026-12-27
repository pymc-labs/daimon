"""Adapter delegation and UI safety against the published backend service contract.

The stub is a call recorder, not evidence of persistence or backend support.
"""

import json
import os
import re
import subprocess
import sys
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import discord
import httpx
import pytest
from daimon.adapters.cli.commands import agents as cli
from daimon.adapters.cli.tenant import TenantSelector
from daimon.adapters.discord.agent_setup import details_view as dv
from daimon.adapters.discord.agent_setup import hydrate as dh
from daimon.adapters.discord.agent_setup.state import PanelState
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.tools import agents as mcp_agents
from daimon.adapters.slack.agent_setup import actions as sa
from daimon.adapters.slack.agent_setup import panel_views as sv
from daimon.adapters.slack.agent_setup.actions import load_details_view as read_slack_details
from daimon.adapters.slack.agent_setup.state import (
    PanelMetadata,
    decode_panel_metadata,
    encode_panel_metadata,
)
from daimon.adapters.teams import setup_card as tc
from daimon.adapters.teams import setup_panel as tp
from daimon.adapters.teams.card_actions import Actor
from daimon.core import channel_backend as cb
from daimon.core import selfhosted_models
from daimon.core.agent_details import AgentDetails
from daimon.core.authz import Subject
from daimon.core.config import Settings, TurnSettings
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.model_hosts import host_options, hosts_words
from daimon.core.model_switch import (
    ModelPicker,
    SwitchRefusal,
    panel_actor,
    panel_edit_deps,
    pick_or_refusal,
    preview_model_switch,
)
from daimon.core.pricing import ProviderPrice
from daimon.core.scope import DeploymentDefault
from daimon.core.selfhosted_models import ModelOffer, OfferedModel, SelfhostedOffer
from daimon.core.stores import security_audit
from daimon.core.stores.domain import (
    HostRule,
    ModelHost,
    Role,
    SelfHostedSetupRow,
    TenantBackendPolicy,
)
from daimon.testing.db import DatabasePreflight, require_owned_sessionmaker
from daimon.testing.factories import (
    make_account,
    make_cli_principal,
    make_platform_principal,
    make_tenant,
)
from daimon.testing.ma_models import ma_agent, ma_environment
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import ModelRef
from mux.testing.drivers.anthropic.ma import MARouter, list_response
from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport
from pydantic import BaseModel
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

TENANT = derive_tenant_uuid(platform="discord", workspace_id="2001")
ACCOUNT = uuid.uuid4()
AGENT = uuid.uuid4()


class Preview(BaseModel):
    tenant_id: uuid.UUID = TENANT
    agent_id: uuid.UUID = AGENT
    target_backend: str = "openai"
    setting_revision: int = 4
    policy_revision: str = "policy-digest"
    unsupported_skills: tuple[str, ...] = ("legacy skill",)
    unsupported_mcps: tuple[str, ...] = ("private connector",)
    unsupported_capabilities: tuple[str, ...] = ("native schedules",)
    shared_thread_limits: tuple[str, ...] = ("per caller only",)
    cost_line: str = "List price: unknown. Worst case per reply: unknown."
    allowed: bool = True
    digest: str = "d" * 64
    target_model: str | None = None
    declared_drops: tuple[str, ...] = ()


@dataclass(frozen=True)
class BackendActor:
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    subject: Subject


class Refused(DaimonError):
    def __init__(self, reason):
        self.reason = reason
        super().__init__(reason)


class Factory:
    @asynccontextmanager
    async def __call__(self):
        yield object()

    def __init__(self):
        self.begins = 0

    @asynccontextmanager
    async def begin(self):
        self.begins += 1
        yield object()


@pytest.fixture
def seam(monkeypatch):
    calls = []
    factory = Factory()
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql://daimon:daimon@localhost:5432/daimon_test_stub"},
            "anthropic": {"api_key": "offline-owned"},
            "cli": {"local_user": "operator"},
            "turn": {"channel_backends": True},
        }
    )
    agent = SimpleNamespace(
        tenant_id=TENANT,
        agent_id=AGENT,
        name="analyst",
        configuration_digest="current",
        model="claude-opus-5-5",
    )
    service = SimpleNamespace(enabled=True, _sessions=factory, _deployment=settings)
    service.preview = AsyncMock(
        side_effect=lambda actual, target, model=None, settings=None: Preview(
            target_backend=target or DEFAULT_BACKEND
        )
    )
    service.current = AsyncMock(return_value=None)
    # The owner-or-admin read; this fake has no owners, so admins only.
    service.may_edit = AsyncMock(side_effect=lambda actual, actor: actor.subject.is_admin)
    service.edit_refusal = AsyncMock(
        side_effect=lambda actual, actor: (
            None if actor.subject.is_admin else "owner_or_admin_required"
        )
    )
    policy = TenantBackendPolicy(
        tenant_id=TENANT, revision="1", enabled_backends=("anthropic", "openai", "gemini")
    )
    service.tenant_policy = AsyncMock(return_value=policy)
    service.model_offer = AsyncMock(return_value=ModelOffer(policy, None))
    # Core's own selection check, reading the offer this fake serves.
    monkeypatch.setattr(
        selfhosted_models,
        "load_model_offer",
        AsyncMock(side_effect=lambda *a, **kw: service.model_offer.return_value),
    )
    service.selection_model = cb.AgentBackendService.selection_model.__get__(service)
    service.read_selection = cb.AgentBackendService.read_selection.__get__(service)
    service.hosts = cb.AgentBackendService.hosts.__get__(service)
    service.refused = None

    async def change(actual, target, local, actor, *, model=None, settings=None):
        calls.append((actual, target, local, actor))
        if service.refused:
            raise Refused(service.refused)
        return SimpleNamespace(backend=target, local=local + 1, model=model)

    async def clear(actual, local, actor):
        return await change(actual, None, local, actor)

    service.set_backend = AsyncMock(side_effect=change)
    service.clear_backend = AsyncMock(side_effect=clear)
    loader = AsyncMock(return_value=agent)
    constructor = MagicMock(return_value=service)
    monkeypatch.setattr(
        cb,
        "backend_selection_enabled",
        lambda settings: settings.path == "mux" and settings.channel_backends,
        raising=False,
    )
    monkeypatch.setattr(cb, "make_backend_service", constructor, raising=False)
    monkeypatch.setattr(cb, "load_backend_agent", loader, raising=False)
    monkeypatch.setattr(cb, "BackendActor", BackendActor, raising=False)
    monkeypatch.setattr(cb, "AgentBackendRefused", Refused, raising=False)
    monkeypatch.setattr(cli, "resolve_tenant_override", AsyncMock(return_value=TENANT))
    monkeypatch.setattr(cli, "discover_tenant", AsyncMock(return_value=TENANT))
    monkeypatch.setattr(
        cli,
        "get_or_create_cli_principal",
        AsyncMock(return_value=SimpleNamespace(account_id=ACCOUNT, os_user="operator")),
    )
    monkeypatch.setattr(
        sa,
        "get_or_create_platform_principal",
        AsyncMock(return_value=SimpleNamespace(account_id=ACCOUNT)),
    )
    monkeypatch.setattr(sa, "resolve_is_admin", AsyncMock(return_value=True))
    monkeypatch.setattr(sa, "record_panel_write", AsyncMock())
    monkeypatch.setattr(sa, "post_ephemeral", AsyncMock())
    monkeypatch.setattr(
        sa, "load_details_view", AsyncMock(return_value={"type": "modal", "blocks": []})
    )
    monkeypatch.setattr(dv, "record_panel_write", AsyncMock())
    monkeypatch.setattr(tp, "record_panel_write", AsyncMock())
    monkeypatch.setattr(tp, "get_or_create_account", AsyncMock(return_value=ACCOUNT))
    runtime = SimpleNamespace(
        settings=settings,
        sessionmaker=factory,
        session_factory=factory,
        anthropic=object(),
        client=object(),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        turn_deps=None,
    )
    return SimpleNamespace(
        calls=calls,
        factory=factory,
        settings=settings,
        agent=agent,
        service=service,
        loader=loader,
        constructor=constructor,
        runtime=runtime,
    )


def details():
    return AgentDetails(
        ma_agent_id="ag_analyst",
        name="analyst",
        purpose="Analysis",
        model_id="claude-opus-5-5",
        model_display_name="Opus",
        daimon_managed=False,
        created_by_is_workspace=True,
        created_at=datetime(2026, 10, 1, tzinfo=UTC),
        answers_in=(),
        answers_here=False,
        repo=None,
        skills=(),
        mcp_servers=(),
        keys=(),
        applies_note="Next message",
    )


def discord_view(seam, *, picker=None, switch_value=None):
    state = PanelState(
        roster=[],
        selected=None,
        account_id=ACCOUNT,
        guild_id=2001,
        is_admin=True,
        details=details(),
        model_picker=picker,
    )
    return dv.DetailsView(
        state,
        runtime=seam.runtime,
        allowed_user_id=42,
        details=state.details,
        switch_value=switch_value,
    )


def interaction(*, admin=True, user_id=42, guild_id=2001):
    event = MagicMock()
    event.user = MagicMock(spec=discord.Member)
    event.user.id = user_id
    event.user.guild_permissions.administrator = admin
    event.user.guild_permissions.manage_guild = False
    event.guild.owner_id = 999
    event.guild_id = guild_id
    event.response.is_done = MagicMock(return_value=False)
    event.response.defer = AsyncMock()
    event.response.send_message = AsyncMock()
    event.response.edit_message = AsyncMock()
    event.followup.send = AsyncMock()
    event.edit_original_response = AsyncMock()
    return event


async def test_flag_off_panels_and_mcp_registration_do_not_expose_backend_controls(seam):
    seam.settings.turn = TurnSettings(channel_backends=False)
    view = discord_view(seam)
    assert not any(
        isinstance(item, discord.ui.Select) and item.placeholder == "Model"
        for item in view.walk_children()
    )
    mcp = FastMCP()
    mcp_agents.register_agent_tools(mcp, seam.runtime)
    assert "set_agent_backend" not in {tool.name for tool in await mcp.list_tools()}
    seam.loader.assert_not_awaited()
    seam.constructor.assert_not_called()


async def test_direct_mcp_tool_registered_once_when_enabled(seam):
    mcp = FastMCP()
    mcp_agents.register_agent_tools(mcp, seam.runtime)
    names = [tool.name for tool in await mcp.list_tools()]
    assert names.count("set_agent_backend") == 1
    assert names.count("request_agent_backend_switch") == 1


def _selfhosted_offer(policy: TenantBackendPolicy, *models: str, default: str) -> ModelOffer:
    price = ProviderPrice(
        provider="selfhosted",
        model="m",
        checked_on=datetime(2026, 12, 1, tzinfo=UTC).date(),
        input=Decimal(1),
        output=Decimal(2),
        cache_read=Decimal(0),
    )
    offered = tuple(
        OfferedModel(
            id=model,
            name=model,
            provider="gateway",
            context_window=None,
            max_output_tokens=None,
            input=frozenset({"text"}),
            supports=frozenset({"tools"}),
            price=price,
            request_usd=Decimal(0),
            price_source="reported",
            fetched_at=datetime(2026, 12, 1, tzinfo=UTC),
        )
        for model in models
    )
    setup = SelfHostedSetupRow(
        tenant_id=TENANT,
        environment_id="sh_env",
        agent_id="sh_agent",
        harness_origin="https://harness.example",
        auth_ref="TOKEN",
        default_model=default,
    )
    return ModelOffer(policy, SelfhostedOffer(setup, offered))


@pytest.mark.parametrize(("named", "stored"), [(None, "gateway/b"), ("gateway/a", "gateway/a")])
async def test_direct_mcp_stores_the_self_hosted_model_the_offer_gives(
    seam, monkeypatch, named, stored
):
    """No model named stores the team's default; a named one is stored as offered."""
    policy = seam.service.model_offer.return_value.policy
    seam.service.model_offer.return_value = _selfhosted_offer(
        policy, "gateway/a", "gateway/b", default="gateway/b"
    )
    revision = SimpleNamespace(backend="selfhosted", model=stored, local=5)
    change = AsyncMock(return_value=SimpleNamespace(revision=revision))
    monkeypatch.setattr(mcp_agents, "change_model", change)
    auth = AuthIdentity(account_id=ACCOUNT, tenant_id=TENANT, role=Role.ADMIN, is_admin=True)
    result = await mcp_agents._set_agent_backend_impl(
        seam.runtime, auth, "analyst", backend="selfhosted", model=named, expected_revision=4
    )
    assert change.await_args.args[1] == ModelRef(provider="selfhosted", id=stored)
    assert (result["backend"], result["model"]) == ("selfhosted", stored)


@pytest.mark.parametrize("backend", ["anthropic", "openai", "gemini", None])
async def test_direct_mcp_uses_preview_and_reread_for_shared_service_cas(seam, backend):
    auth = AuthIdentity(account_id=ACCOUNT, tenant_id=TENANT, role=Role.ADMIN, is_admin=True)
    result = await mcp_agents._set_agent_backend_impl(
        seam.runtime, auth, "analyst", backend=backend, expected_revision=4
    )
    assert seam.loader.await_count == 2
    _, target, local, actor = seam.calls[0]
    assert (target, local) == (backend, 4), "the write carries the preview's revision only"
    # A model write builds core's own actor; the fields are what matter.
    assert (actor.tenant_id, actor.account_id, actor.subject) == (
        TENANT,
        ACCOUNT,
        Subject(is_admin=True),
    )
    assert result["revision"] == 5
    assert result["preview"]["cost_line"] == Preview().cost_line
    # Each person's own conversation follows the switch on their next message (#1495).
    assert "Each person's own conversation with analyst moves to " in result["applies"]
    assert "on their next message; shared threads " in result["applies"]
    assert "existing threads" not in result["applies"].lower()


@pytest.mark.parametrize("admin,agent_key", [(False, False), (True, True)])
async def test_direct_mcp_refuses_untrusted_admin_evidence_before_lookup(seam, admin, agent_key):
    auth = AuthIdentity(
        account_id=ACCOUNT,
        tenant_id=TENANT,
        role=Role.ADMIN,
        is_admin=admin,
        agent_id=AGENT if agent_key else None,
    )
    with pytest.raises(ToolError):
        await mcp_agents._set_agent_backend_impl(seam.runtime, auth, "analyst", backend="openai")
    if agent_key:
        seam.loader.assert_not_awaited()
    else:
        # Whether a member owns the agent is known only once it is resolved.
        seam.service.preview.assert_not_awaited()
    assert seam.calls == []


@pytest.mark.parametrize("reason", ["stale_revision", "backend_not_allowed", "tenant_mismatch"])
async def test_direct_mcp_preserves_shared_service_refusal(seam, reason):
    seam.service.refused = reason
    auth = AuthIdentity(account_id=ACCOUNT, tenant_id=TENANT, role=Role.ADMIN, is_admin=True)
    with pytest.raises(ToolError, match=reason):
        await mcp_agents._set_agent_backend_impl(seam.runtime, auth, "analyst", backend="openai")


async def test_chat_turn_is_pointed_at_the_chat_switch_tool(seam):
    """In chat the headless tool refuses and names the one that also moves the thread."""
    auth = AuthIdentity(
        account_id=ACCOUNT, tenant_id=TENANT, role=Role.ADMIN, is_admin=True, chat_agent_id=AGENT
    )
    with pytest.raises(ToolError, match="request_agent_backend_switch"):
        await mcp_agents._set_agent_backend_impl(seam.runtime, auth, "analyst", backend="openai")
    seam.loader.assert_not_awaited()
    assert seam.calls == []


@pytest.mark.parametrize("backend", ["openai", "gemini", None])
async def test_cli_set_clear_uses_the_same_bound_preview_and_actor(seam, backend):
    console = Console(file=StringIO(), force_terminal=False, highlight=False)
    await cli.agents_backend_change(
        rt=seam.runtime, console=console, name="analyst", backend=backend, yes=True, as_json=True
    )
    value = json.loads(console.file.getvalue())
    assert value["backend"] == backend
    assert value["preview"]["unsupported_skills"] == ["legacy skill"]
    assert seam.loader.await_count == 2
    assert seam.calls[0][1] == backend
    assert seam.calls[0][2] == 4
    assert seam.calls[0][3].tenant_id == TENANT
    assert seam.calls[0][3].subject.is_admin


def slack_meta(**kwargs):
    return PanelMetadata(
        team_id="T1", channel_id="C1", view="details", agent_name="analyst", **kwargs
    )


async def slack_dispatch(seam, client, *, action_id, meta=None, action=None):
    await sa._dispatch_panel_action(
        seam.runtime,
        client,
        {"view": {"id": "V1", "hash": "current"}},
        action=action or {},
        action_id=action_id,
        meta=meta or slack_meta(),
        tenant_id=TENANT,
        team_id="T1",
        user_id="U1",
    )


async def test_slack_switch_on_an_old_modal_applies_its_pick(seam, monkeypatch):
    """Switch on a modal from before picks applied at once picks its model; the digest is ignored."""
    pick = AsyncMock(return_value=SimpleNamespace(lines=()))
    monkeypatch.setattr(sa, "pick_or_refusal", pick)
    client = SimpleNamespace(views_update=AsyncMock())
    meta = slack_meta(backend_revision=3, backend_digest="d" * 64, backend_target="openai:gpt-6")
    await slack_dispatch(seam, client, action_id=sv.ACTION_BACKEND_CONFIRM, meta=meta)
    assert pick.await_args is not None, "the old Switch press is a pick"
    assert pick.await_args.kwargs["value"] == "openai:gpt-6", "it picks the modal's model"
    client.views_update.assert_awaited_once()


def test_slack_metadata_defaults_stay_identical_and_malformed_revision_is_refused():
    raw = encode_panel_metadata(slack_meta())
    assert json.loads(raw) == {"t": "T1", "c": "C1", "v": "details", "a": "analyst"}
    assert decode_panel_metadata(json.dumps({**json.loads(raw), "br": True})) is None
    assert decode_panel_metadata(json.dumps({**json.loads(raw), "br": -1})) is None


async def test_teams_non_admin_confirmation_refuses_before_lookup(seam, monkeypatch):
    actor = Actor(user_id="person", tenant_id=TENANT, is_admin=False, conversation_id="chat")
    monkeypatch.setattr(tp, "card_actor", AsyncMock(return_value=actor))
    ctx = SimpleNamespace(
        activity=SimpleNamespace(
            value=SimpleNamespace(
                action=SimpleNamespace(data={"op": "backend_confirm", "agent": "analyst"})
            )
        )
    )
    await tp.SetupPanel(seam.runtime)._act(ctx)
    seam.loader.assert_not_awaited()
    assert seam.calls == []


def test_slack_teams_unconfigured_renderers_keep_backend_control_absent():
    slack = sv.build_details_view(
        details(),
        meta=slack_meta(),
        is_admin=True,
        coding_tools_available=False,
        channel_id="C1",
        attribution=None,
    )
    teams = tc.details_card(details(), here="chat", page=0, coding_tools=False, is_admin=True)
    assert sv.ACTION_BACKEND_SELECT not in json.dumps(slack)
    assert "model_pick" not in teams.model_dump_json()


@pytest.fixture
async def persisted(
    db_preflight: DatabasePreflight, db_nullpool_engine: AsyncEngine, db_clean: None
):
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    require_owned_sessionmaker(sessions)
    async with sessions.begin() as session:
        tenant = await make_tenant(session, workspace_id="2001")
        account = await make_account(session, tenant=tenant)
        await make_cli_principal(session, tenant=tenant, account=account, os_user="operator")
        await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="42"
        )
    settings = Settings.model_validate(
        {
            "database": {"url": str(db_nullpool_engine.url)},
            "anthropic": {"api_key": "offline-owned"},
            "cli": {"local_user": "operator"},
            "turn": {"channel_backends": True},
        }
    )
    service = cb.make_backend_service(sessions, settings.turn, capture_source=cb.NO_CAPTURE)
    actor = cb.BackendActor(tenant.id, account.id, Subject(is_admin=True))
    policy = await service.tenant_policy(tenant.id)
    await service.set_tenant_allowlist(
        tenant.id, ("anthropic", "openai", "gemini"), policy.revision, actor
    )
    native = ma_agent(
        id="actual-owned-agent", tenant_id=str(tenant.id), name="analyst", model="claude-opus-5-5"
    ).model_dump(mode="json")
    native["metadata"]["daimon_name"] = "analyst"
    # Trusted source capture (DD3) additionally reads the real target agent and
    # its deployment environment, as production does: `defaults/config.yaml`
    # ships a non-empty `environment_name`, so the fixture's deployment
    # default carries one too, with a matching environment resource for
    # `find_environment_by_daimon_tag` to find.
    environment = ma_environment(tenant_id=tenant.id)
    environment.metadata["daimon_name"] = "default"
    router = MARouter()
    router.add("GET", rf"/v1/agents/{native['id']}", lambda *_: httpx.Response(200, json=native))
    router.add(
        "GET",
        rf"/v1/environments/{environment.id}",
        lambda *_: httpx.Response(200, json=environment.model_dump(mode="json")),
    )
    router.add(
        "GET", r"/v1/environments", lambda *_: list_response([environment.model_dump(mode="json")])
    )
    return SimpleNamespace(
        sessions=sessions,
        tenant=tenant,
        account=account,
        settings=settings,
        service=service,
        native=native,
        environment=environment,
        router=router,
    )


def replies(trace, native, count):
    for _ in range(count):
        trace.queue(ScriptedReply("GET", "/v1/agents", list_response([native])))


def runtime(persisted, client):
    return SimpleNamespace(
        settings=persisted.settings,
        sessionmaker=persisted.sessions,
        session_factory=persisted.sessions,
        anthropic=client,
        client=client,
        deployment_default=DeploymentDefault(agent_name="analyst", environment_name="default"),
        resolver_cache=new_resolver_cache(),
        turn_deps=None,
    )


#: DD3's trusted source capture (`capture_backend_source`) runs the same
#: obligation check the workers use: this fixture agent has no explicit
#: tools, skills or MCPs, so the only capabilities every real Managed Agent
#: implicitly carries -- memory and its sandbox/environment -- are what a
#: cross-profile switch (anthropic -> openai/gemini) must declare dropped.
#: Anthropic keeps full fidelity (same profile), so it declares nothing.
_CROSS_PROFILE_DROPS = ("memory", "sandbox")


@pytest.mark.parametrize("surface", ["cli", "mcp"])
@pytest.mark.parametrize("backend", ["anthropic", "openai", "gemini"])
async def test_direct_surfaces_persist_set_clear_and_atomic_audit(persisted, surface, backend):
    drops = () if backend == "anthropic" else _CROSS_PROFILE_DROPS
    trace = ScriptedTransport(router=persisted.router)
    replies(trace, persisted.native, 4)
    async with trace.client() as client:
        rt = runtime(persisted, client)
        auth = AuthIdentity(
            tenant_id=persisted.tenant.id,
            account_id=persisted.account.id,
            role=Role.ADMIN,
            is_admin=True,
        )
        if surface == "cli":
            for target in (backend, None):
                console = Console(file=StringIO(), force_terminal=False, highlight=False)
                await cli.agents_backend_change(
                    rt=rt,
                    console=console,
                    name="analyst",
                    backend=target,
                    yes=True,
                    as_json=True,
                    selector=TenantSelector(tenant_id=str(persisted.tenant.id)),
                )
                assert json.loads(console.file.getvalue())["backend"] == target
        else:
            for local, target in enumerate((backend, None)):
                result = await mcp_agents._set_agent_backend_impl(
                    rt, auth, "analyst", backend=target, expected_revision=local
                )
                assert result["backend"] == target and result["revision"] == local + 1
    # Independent store reads, not the result returned by the write.
    async with persisted.sessions() as session:
        rows = await security_audit.list_events(session, tenant_id=persisted.tenant.id)
    writes = [row for row in rows if row.operation in ("set", "clear")]
    assert [row.operation for row in writes] == ["set", "clear"]
    assert all(
        row.account_id == persisted.account.id and row.outcome == "allowed" for row in writes
    )
    # What the provider can't carry applies and is recorded, never asked about.
    expected = "completed" + ("; declared_drops=" + ",".join(drops) if drops else "")
    assert writes[0].reason == expected, "the set records what it turned off"
    agent = cb.BackendAgent(
        tenant_id=persisted.tenant.id,
        agent_id=writes[0].agent_id,
        name="analyst",
        configuration_digest="unused-read-only",
    )
    current = await persisted.service.current(agent)
    assert current.local == 2 and current.backend is None and current.previous_local == 1
    previous = await persisted.service.revision(agent, 1)
    assert previous.backend == backend
    # DD3's trusted source capture reads the real target agent and its
    # deployment environment on every "set" preview (never on "clear"): once
    # from the top-level `service.preview`, once more from `_change`'s own
    # re-preview just before the write. Both are plain read-only GETs; "clear"
    # makes none.
    capture = [
        ("GET", "/v1/agents/actual-owned-agent"),
        ("GET", "/v1/environments"),
        ("GET", "/v1/agents/actual-owned-agent"),
        ("GET", "/v1/environments/env_test"),
    ]
    assert [(r.method, r.path) for r in trace.requests] == [
        ("GET", "/v1/agents"),
        *capture,
        ("GET", "/v1/agents"),
        *capture,
        ("GET", "/v1/agents"),
        ("GET", "/v1/agents"),
    ]
    assert not trace.replies and not trace.violations


async def test_agent_changed_after_the_preview_still_switches(persisted):
    """A write reads the agent afresh, so an edit after the preview never refuses it."""
    changed = {**persisted.native, "description": "Changed after the preview"}
    calls = {"agent": 0}

    def get_agent(*_):
        # Each capture reads the agent by id twice (once directly, once more
        # inside `capture_preparation_source`'s own fresh read): keep the
        # first capture entirely on the original agent and only flip to the
        # changed one once the first capture has fully completed, so the
        # mutation lands cleanly between the two captures, not inside one.
        calls["agent"] += 1
        return httpx.Response(200, json=persisted.native if calls["agent"] <= 2 else changed)

    router = MARouter()
    router.add("GET", rf"/v1/agents/{persisted.native['id']}", get_agent)
    router.add(
        "GET",
        rf"/v1/environments/{persisted.environment.id}",
        lambda *_: httpx.Response(200, json=persisted.environment.model_dump(mode="json")),
    )
    router.add(
        "GET",
        r"/v1/environments",
        lambda *_: list_response([persisted.environment.model_dump(mode="json")]),
    )
    trace = ScriptedTransport(router=router)
    replies(trace, persisted.native, 2)
    async with trace.client() as client:
        auth = AuthIdentity(
            tenant_id=persisted.tenant.id,
            account_id=persisted.account.id,
            role=Role.ADMIN,
            is_admin=True,
        )
        result = await mcp_agents._set_agent_backend_impl(
            runtime(persisted, client), auth, "analyst", backend="anthropic"
        )
    assert result["revision"] == 1, "the switch applied at the preview's revision"
    async with persisted.sessions() as session:
        rows = await security_audit.list_events(session, tenant_id=persisted.tenant.id)
    assert [row.operation for row in rows] == ["allowlist", "set"], "one audited write"
    assert not trace.replies and not trace.violations


async def test_cli_disabled_refuses_before_database_or_agent_lookup(seam):
    seam.settings.turn = TurnSettings(channel_backends=False)
    with pytest.raises(cli.StoreError, match="disabled"):
        await cli.agents_backend_change(
            rt=seam.runtime,
            console=Console(file=StringIO()),
            name="analyst",
            backend="openai",
            yes=True,
            as_json=True,
        )
    assert seam.factory.begins == 0
    seam.loader.assert_not_awaited()
    seam.constructor.assert_not_called()


async def test_mcp_set_clear_schema_requires_explicit_target(seam):
    mcp = FastMCP()
    mcp_agents.register_agent_tools(mcp, seam.runtime)
    tool = next(tool for tool in await mcp.list_tools() if tool.name == "set_agent_backend")
    assert "backend" in tool.parameters["required"]
    assert {
        alternative.get("type") for alternative in tool.parameters["properties"]["backend"]["anyOf"]
    } == {"string", "null"}


async def test_missing_actual_sdk_agent_is_a_typed_mcp_refusal(persisted):
    trace = ScriptedTransport()
    trace.queue(ScriptedReply("GET", "/v1/agents", list_response([])))
    async with trace.client() as client:
        auth = AuthIdentity(
            tenant_id=persisted.tenant.id,
            account_id=persisted.account.id,
            role=Role.ADMIN,
            is_admin=True,
        )
        with pytest.raises(ToolError, match="agent_not_found"):
            await mcp_agents._set_agent_backend_impl(
                runtime(persisted, client), auth, "missing", backend="openai"
            )
    async with persisted.sessions() as session:
        rows = await security_audit.list_events(session, tenant_id=persisted.tenant.id)
    assert [row.operation for row in rows] == ["allowlist"]
    assert not trace.replies and not trace.violations


def cli_registration_probe(tmp_path, *, enabled):
    # A fresh process witnesses the public command tree, with no ambient settings
    # or local .env. Help needs neither a database nor provider credentials.
    env = {"PATH": os.defpath, "LANG": "C.UTF-8", "COLUMNS": "80", "LINES": "24"}
    if enabled is not None:
        env["DAIMON_TURN__CHANNEL_BACKENDS"] = enabled
    program = """
import click
import json
from daimon.adapters.cli.commands.agents import agents_app
from daimon.adapters.cli.main import app
from typer.main import get_command
from typer.testing import CliRunner
runner = CliRunner()
help_result = runner.invoke(agents_app, ["--help"])
backend_result = runner.invoke(agents_app, ["backend", "--help"])
root_result = runner.invoke(app, ["agents", "--help"])
command = get_command(agents_app)
context = click.Context(command)
print(json.dumps({"groups": [name for name in command.list_commands(context)
    if isinstance(command.get_command(context, name), click.Group)],
    "help": help_result.stdout, "exit": help_result.exit_code,
    "backend_help": backend_result.stdout, "backend_exit": backend_result.exit_code,
    "backend_output": backend_result.output,
    "root_help": root_result.stdout, "root_exit": root_result.exit_code}))
"""
    result = subprocess.run(
        [sys.executable, "-c", program],
        env=env,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    return json.loads(result.stdout)


# Unset means on (the default); this is the operator stop.
def test_disabled_cli_retains_exact_legacy_command_tree_and_help(tmp_path):
    actual = cli_registration_probe(tmp_path, enabled="false")
    # Actual unchanged-parent CliRunner stdout, captured by the independent
    # review at 9152b5a; no runtime dependence on Git history/shallow CI clones.
    reference = json.loads(
        (Path(__file__).parent / "data/agent_backend_cli_legacy_help.json").read_text()
    )
    assert actual["exit"] == actual["root_exit"] == 0
    assert actual["groups"] == ["rule", "owner", "tool-rules"]
    # This checks that enabling the backend feature does not alter the
    # pre-existing CLI surface. The tool-rules, owner, convert and rename commands are
    # independently added.
    added_lines: list[str] = []
    others: list[str] = []
    added = False
    for line in actual["help"].splitlines(keepends=True):
        starts = any(f"│ {name} " in line for name in ("tool-rules", "owner", "convert", "rename"))
        # A description that wraps goes on a line with no name; it follows its command.
        added = starts or (added and re.match(r"│  +\S", line) is not None)
        (added_lines if added else others).append(line)
    assert len([line for line in added_lines if re.match(r"│ \S", line)]) == 4, (
        f"one help entry per added command: {added_lines}"
    )
    assert "".join(others) == reference["stdout"]
    assert actual["backend_exit"] == 2
    assert [
        line.strip("│ ")
        for line in actual["backend_output"].splitlines()
        if "No such command" in line
    ] == ["No such command 'backend'."]
    assert "Did you mean" not in actual["backend_output"]
    assert "backend" not in actual["root_help"]


def test_enabled_cli_registers_backend_set_clear_once(tmp_path):
    actual = cli_registration_probe(tmp_path, enabled="true")
    assert actual["exit"] == actual["root_exit"] == actual["backend_exit"] == 0
    assert actual["groups"] == ["rule", "backend", "owner", "tool-rules"]
    assert "backend" in actual["help"] and "backend" in actual["root_help"]
    assert "set" in actual["backend_help"] and "clear" in actual["backend_help"]


@pytest.mark.parametrize(
    "arguments", [["--help"], ["version"], ["run", "--help"], ["help", "agents"]]
)
def test_unrelated_cli_commands_do_not_parse_malformed_turn_settings(tmp_path, arguments):
    program = """
import json, sys
from daimon.adapters.cli.main import app
from typer.testing import CliRunner
result = CliRunner().invoke(app, json.loads(sys.argv[1]))
print(json.dumps({"exit": result.exit_code, "output": result.output,
                  "exception": repr(result.exception)}))
"""
    result = subprocess.run(
        [sys.executable, "-c", program, json.dumps(arguments)],
        cwd=tmp_path,
        env={"PATH": os.defpath, "DAIMON_TURN__CHANNEL_BACKENDS": "not-a-boolean"},
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    actual = json.loads(result.stdout)
    assert actual["exit"] == 0, actual
    assert actual["output"].strip()
    assert "ValidationError" not in actual["exception"]


@pytest.mark.parametrize("backend", ["anthropic", "openai", "gemini", None])
async def test_direct_mcp_preview_only_reads_without_mutation_or_source_reread(seam, backend):
    auth = AuthIdentity(account_id=ACCOUNT, tenant_id=TENANT, role=Role.ADMIN, is_admin=True)
    result = await mcp_agents._set_agent_backend_impl(
        seam.runtime,
        auth,
        "analyst",
        backend=backend,
        preview_only=True,
    )
    assert result["applied"] is False
    assert result["preview"]["target_backend"] == (backend or "anthropic")
    assert "revision" not in result
    assert seam.loader.await_count == 1
    assert seam.calls == []
    seam.service.set_backend.assert_not_awaited()
    seam.service.clear_backend.assert_not_awaited()


@pytest.mark.parametrize("context", ["chat_agent_id", "slack_turn_context_id"])
@pytest.mark.parametrize("preview_only", [False, True])
async def test_direct_mcp_refuses_each_chat_credential_before_any_lookup(
    seam, context, preview_only
):
    auth = AuthIdentity(
        account_id=ACCOUNT,
        tenant_id=TENANT,
        role=Role.ADMIN,
        is_admin=True,
        **{context: uuid.uuid4()},
    )
    with pytest.raises(ToolError, match="request_agent_backend_switch"):
        await mcp_agents._set_agent_backend_impl(
            seam.runtime,
            auth,
            "analyst",
            backend="openai",
            preview_only=preview_only,
        )
    seam.loader.assert_not_awaited()
    assert seam.calls == []


async def test_details_hydration_hides_the_model_select_when_unreadable(seam, monkeypatch):
    seam.settings.github = SimpleNamespace(fallback_pat=None, app_id=None, app_private_key=None)
    seam.settings.mcp = SimpleNamespace(public_url=None, jwt_secret=None)
    for module in (dh, sa):
        monkeypatch.setattr(module, "identity_enabled_for", lambda *a: False)
    # An agent that can't be read has no select on any panel.
    for module in (dh, sa, tp):
        monkeypatch.setattr(module, "read_picker", AsyncMock(return_value=None))
    monkeypatch.setattr(dh, "load_agent_details", AsyncMock(return_value=details()))
    state = PanelState(
        roster=[],
        selected=None,
        account_id=ACCOUNT,
        guild_id=2001,
        is_admin=True,
    )
    actual = await dh.load_details_for(
        seam.runtime,
        state=state,
        agent=SimpleNamespace(
            name="analyst",
            ma_agent_id="ag_analyst",
        ),
    )
    assert actual.name == "analyst"
    assert state.model_picker is None
    monkeypatch.setattr(sa, "load_panel_roster", AsyncMock(return_value=object()))
    monkeypatch.setattr(sa, "load_panel_details", AsyncMock(return_value=details()))
    monkeypatch.setattr(sa, "resolve_attributions", AsyncMock(return_value={}))
    monkeypatch.setattr(sa, "coding_tools_available", lambda *a: False)
    modal = await read_slack_details(
        seam.runtime,
        tenant_id=TENANT,
        meta=PanelMetadata(team_id="T1", channel_id="C1", agent_name="analyst", view="details"),
        agent_name="analyst",
        is_admin=True,
    )
    assert modal is not None and "analyst" in str(modal)
    assert sv.ACTION_BACKEND_SELECT not in str(modal)
    panel = tp.SetupPanel(seam.runtime)
    panel._roster = AsyncMock(
        return_value=SimpleNamespace(
            rows=[
                SimpleNamespace(
                    name="analyst",
                    ma_agent_id="ag_analyst",
                )
            ]
        )
    )
    monkeypatch.setattr(tp, "load_agent_details", AsyncMock(return_value=details()))
    monkeypatch.setattr(tp, "load_grants_panel", AsyncMock(return_value=None))
    actor = Actor(user_id="admin", tenant_id=TENANT, is_admin=True, conversation_id="conversation")
    card = await panel._details(actor, "analyst", 0)
    assert card is not None and "analyst" in card.model_dump_json()
    assert "model_pick" not in card.model_dump_json()
    assert seam.calls == []


async def test_missing_sdk_source_is_absent_selection_with_no_write(persisted):
    trace = ScriptedTransport()
    trace.queue(ScriptedReply("GET", "/v1/agents", list_response([])))
    async with trace.client() as client:
        result = await persisted.service.read_selection(
            client, tenant_id=persisted.tenant.id, agent_name="missing"
        )
    assert result is None
    assert not trace.replies and not trace.violations
    async with persisted.sessions() as session:
        rows = await security_audit.list_events(session, tenant_id=persisted.tenant.id)
    assert [row.operation for row in rows] == ["allowlist"]


@pytest.mark.parametrize("typed", [True, False])
async def test_selection_read_swallows_only_typed_preview_refusal(persisted, typed):
    trace = ScriptedTransport()
    replies(trace, persisted.native, 1)
    error = (
        cb.AgentBackendRefused("preview_unavailable") if typed else RuntimeError("renderer broke")
    )

    def unavailable(*a):
        raise error

    service = cb.AgentBackendService(persisted.sessions, enabled=True, cost_line=unavailable)
    async with trace.client() as client:
        if typed:
            assert (
                await service.read_selection(
                    client, tenant_id=persisted.tenant.id, agent_name="analyst"
                )
                is None
            )
        else:
            with pytest.raises(RuntimeError) as caught:
                await service.read_selection(
                    client, tenant_id=persisted.tenant.id, agent_name="analyst"
                )
            assert caught.value is error
    assert not trace.replies and not trace.violations


async def test_disabled_selection_read_does_not_touch_client_or_database():
    def refuse(*a, **kw):
        raise AssertionError("disabled selection tried IO")

    service = cb.AgentBackendService(refuse, enabled=False)
    assert await service.read_selection(object(), tenant_id=TENANT, agent_name="analyst") is None


async def _gemini_value(persisted):
    offer = await persisted.service.model_offer(persisted.tenant.id)
    from daimon.core.models_catalog import list_model_choices

    choices = list_model_choices(
        offer=offer, default=ModelRef(provider="anthropic", id="claude-opus-5-5")
    )
    return next(choice.value for choice in choices if choice.provider == "gemini")


async def test_panel_pick_across_providers_applies_at_once(persisted):
    """A cross-provider pick is written in one step, with what is off shown as information."""
    trace = ScriptedTransport(router=persisted.router)
    replies(trace, persisted.native, 12)
    value = await _gemini_value(persisted)
    async with trace.client() as client:
        edit = panel_edit_deps(
            persisted.settings,
            client=client,
            session_factory=persisted.sessions,
            resolver_cache=new_resolver_cache(),
            deployment_default=DeploymentDefault(agent_name="analyst", environment_name="default"),
        )
        # This fixture stores its write without a source capture.
        service = cb.make_backend_service(
            persisted.sessions, persisted.settings.turn, capture_source=None
        )
        actor = panel_actor(
            tenant_id=persisted.tenant.id,
            account_id=persisted.account.id,
            subject=Subject(is_admin=True),
        )
        shown = await preview_model_switch(
            service, edit, actor=actor, agent_name="analyst", value=value
        )
        assert shown.preview is not None, "a cross-provider pick is previewed"
        done = await pick_or_refusal(
            service, edit, actor=actor, agent_name="analyst", value=value, admin=True
        )
        assert not isinstance(done, SwitchRefusal), getattr(done, "line", "")
        assert done.lines == shown.lines(), "the pick says what the preview showed is off"
        agent = await cb.load_backend_agent(
            client, persisted.sessions, tenant_id=persisted.tenant.id, agent_name="analyst"
        )
        current = await service.current(agent)
    assert current is not None and current.backend == "gemini"


def _picker():
    from daimon.core.models_catalog import list_model_choices

    current = ModelRef(provider="anthropic", id="claude-opus-5-5")
    return ModelPicker(choices=list_model_choices(offer=None, default=current), current=current)


def test_each_panel_shows_one_model_select_with_the_current_pick(seam):
    picker = _picker()
    view = discord_view(seam, picker=picker)
    selects = [i for i in view.walk_children() if isinstance(i, discord.ui.Select)]
    assert [s.placeholder for s in selects] == ["Model"], "one select on the Discord panel"
    assert any(option.default for option in selects[0].options)
    slack = json.dumps(
        sv.build_details_view(
            details(),
            meta=slack_meta(),
            is_admin=True,
            coding_tools_available=False,
            channel_id="C1",
            attribution=None,
            model_picker=picker,
        )
    )
    assert slack.count(sv.ACTION_BACKEND_SELECT) == 1, "one select on the Slack panel"
    card = tc.details_card(
        details(), here="chat", page=0, coding_tools=False, is_admin=True, model_picker=picker
    ).model_dump_json()
    assert card.count('"id":"model_pick"') == 1, "one select on the Teams card"


def test_each_panel_offers_an_effort_select_only_where_the_provider_has_levels(seam):
    picker = _picker()
    assert picker.efforts == (), "Claude keeps its effort on the agent record"
    openai = ModelPicker(
        choices=picker.choices,
        current=ModelRef(provider="openai", id="gpt-6-astra"),
        efforts=("low", "medium", "high"),
        effort="medium",
    )

    def discord_selects(shown: ModelPicker) -> list[str]:
        view = discord_view(seam, picker=shown)
        return [
            str(s.placeholder) for s in view.walk_children() if isinstance(s, discord.ui.Select)
        ]

    def slack_view(shown: ModelPicker) -> str:
        return json.dumps(
            sv.build_details_view(
                details(),
                meta=slack_meta(),
                is_admin=True,
                coding_tools_available=False,
                channel_id="C1",
                attribution=None,
                model_picker=shown,
            )
        )

    def teams_card(shown: ModelPicker) -> str:
        return tc.details_card(
            details(), here="chat", page=0, coding_tools=False, is_admin=True, model_picker=shown
        ).model_dump_json()

    assert discord_selects(picker) == ["Model"]
    assert discord_selects(openai) == ["Model", "Effort"]
    assert sv.ACTION_EFFORT_SELECT not in slack_view(picker)
    assert slack_view(openai).count(sv.ACTION_EFFORT_SELECT) == 1
    assert '"id":"effort_pick"' not in teams_card(picker)
    card = teams_card(openai)
    assert card.count('"id":"effort_pick"') == 1 and '"effort_set"' in card


@pytest.mark.parametrize(
    "action,label",
    [("switch_back_to_claude", "Switch back to Claude"), ("fresh_preview", "Try again")],
)
def test_a_refusal_offers_its_one_way_out_on_every_panel(seam, action, label):
    from daimon.core.model_switch import SwitchRefusal

    refusal = SwitchRefusal("It can't run right now.", action, "unsupported")
    teams = tc.model_switch_card(
        (refusal.line,), agent_name="analyst", value="gemini:x", action=action
    ).model_dump_json()
    slack = json.dumps(
        sv.build_model_switch_view(
            (refusal.line,),
            meta=slack_meta(backend_target="gemini:x"),
            action=action,
        )
    )
    view = discord_view(seam, picker=_picker())
    discord_labels = [
        c.label
        for c in dv.DetailsView(
            view.state,
            runtime=seam.runtime,
            allowed_user_id=42,
            details=details(),
            refusal=refusal,
            switch_value="gemini:x",
        ).walk_children()
        if isinstance(c, discord.ui.Button)
    ]
    assert label in teams and label in slack and label in discord_labels


def test_each_panel_offers_who_may_run_the_model_with_the_current_rule_chosen(seam):
    rule = HostRule(no_retention=True)
    known = (ModelHost(slug="acme-ai", name="Acme", no_retention=True),)
    picker = replace(_picker(), hosts=host_options(known, rule), hosts_now=hosts_words(rule, known))
    view = discord_view(seam, picker=picker)
    select = [i for i in view.walk_children() if isinstance(i, discord.ui.Select)][-1]
    assert [o.label for o in select.options if o.default] == ["Only hosts that keep no data"]
    slack = json.dumps(
        sv.build_details_view(
            details(),
            meta=slack_meta(),
            is_admin=True,
            coding_tools_available=False,
            channel_id="C1",
            attribution=None,
            model_picker=picker,
        )
    )
    card = tc.details_card(
        details(), here="chat", page=0, coding_tools=False, is_admin=True, model_picker=picker
    ).model_dump_json()
    for option in picker.hosts:
        assert option.value in [o.value for o in select.options], "on Discord"
        assert option.value in slack and option.value in card, "on Slack and Teams"
    assert sv.ACTION_HOST_SELECT in slack and '"hosts_set"' in card
