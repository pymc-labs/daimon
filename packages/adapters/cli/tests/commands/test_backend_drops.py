"""The operator switches on the real source preview: what is off is shown, never asked for."""

from __future__ import annotations

import inspect
import json
import typing
from dataclasses import replace
from io import StringIO

import httpx
import pytest
import typer
from daimon.adapters.cli.commands.agents import agents_backend_change
from daimon.core.authz import Subject
from daimon.core.channel_backend import (
    NO_CAPTURE,
    BackendActor,
    load_backend_agent,
    make_backend_service,
)
from daimon.core.config import Settings
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import security_audit
from daimon.core.stores.domain import HostRule
from daimon.core.stores.identity import get_or_create_cli_principal
from daimon.testing.builders import admit_chat
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.db import require_owned_sessionmaker
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.pytest_plugin import db_preflight as db_preflight
from daimon.testing.selfhosted_offer import offer_hosted_models
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from rich.console import Console
from sqlalchemy.ext.asyncio import async_sessionmaker

from ..harness import build_cli_runtime

pytestmark = pytest.mark.no_cli_local_seed


@pytest.fixture
async def operator(db_preflight, db_nullpool_engine, db_clean, request):
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    try:
        require_owned_sessionmaker(sessions)
    except ValueError:
        pytest.skip("This proof requires an owned database or isolated CI")
    async with sessions.begin() as db:
        platform = getattr(request, "param", "cli")
        tenant = await make_tenant(
            db, platform=platform, workspace_id="2001" if platform == "discord" else "local"
        )
        principal = await get_or_create_cli_principal(db, tenant_id=tenant.id, os_user="operator")
    settings = Settings.model_validate(
        {
            "database": {"url": str(db_nullpool_engine.url)},
            "anthropic": {"api_key": "offline-owned"},
            "cli": {"local_user": "operator"},
            "turn": {"path": "mux", "channel_backends": True, "agent_backends": True},
        }
    )
    agent = ma_agent(tenant_id=tenant.id, name="Research")
    agent.metadata["daimon_name"] = "Research"
    environment = ma_environment(tenant_id=tenant.id)
    environment.metadata["daimon_name"] = "Workspace"
    router, requests = MARouter(), []
    router.add(
        "GET",
        rf"/v1/agents/{agent.id}",
        lambda *_: httpx.Response(200, json=agent.model_dump(mode="json")),
    )
    router.add(
        "GET",
        rf"/v1/environments/{environment.id}",
        lambda *_: httpx.Response(200, json=environment.model_dump(mode="json")),
    )
    router.add("GET", r"/v1/agents", lambda *_: list_response([agent.model_dump(mode="json")]))
    router.add(
        "GET", r"/v1/environments", lambda *_: list_response([environment.model_dump(mode="json")])
    )

    def transport(request):
        requests.append(request)
        return router.dispatch(request)

    async with build_fake_anthropic(transport) as client:
        rt = replace(
            build_cli_runtime(sessions, anthropic=client, settings=settings),
            deployment_default=DeploymentDefault(
                agent_name="Research", environment_name="Workspace"
            ),
        )
        service = make_backend_service(sessions, settings.turn, capture_source=NO_CAPTURE)
        actor = BackendActor(tenant.id, principal.account_id, Subject(is_admin=True, operator=True))
        policy = await service.tenant_policy(tenant.id)
        await service.set_tenant_allowlist(
            tenant.id, ("anthropic", "openai", "gemini"), policy.revision, actor
        )
        yield rt, tenant, agent, environment, requests


async def run(operator, backend="openai", **options):
    rt, *_ = operator
    output = StringIO()
    await agents_backend_change(
        rt=rt,
        console=Console(file=output, width=240),
        name="Research",
        backend=backend,
        yes=True,
        as_json=False,
        **options,
    )
    return output.getvalue()


async def revisions(operator):
    rt, tenant, *_ = operator
    source = await load_backend_agent(
        rt.anthropic, rt.sessionmaker, tenant_id=tenant.id, agent_name="Research"
    )
    return await make_backend_service(
        rt.sessionmaker, rt.settings.turn, capture_source=NO_CAPTURE
    ).current(source)


async def audited(operator) -> str:
    """The last switch's audit line, which names what is off on the new provider."""
    rt, tenant, *_ = operator
    async with rt.sessionmaker() as db:
        rows = await security_audit.list_events(db, tenant_id=tenant.id, tool_name="agent_backend")
    return rows[-1].reason


async def test_a_lossy_switch_applies_with_yes_alone(operator):
    """--yes is the only confirmation: what the provider can't carry is shown, then off."""
    text = await run(operator)
    assert "Won't be available on openai: memory, sandbox" in text, text
    revision = await revisions(operator)
    assert revision.backend == "openai", "the switch was written"
    assert await audited(operator) == "completed; declared_drops=memory,sandbox", (
        "the losses are audited"
    )
    assert all(r.method == "GET" for r in operator[-1]), "the agent itself is never edited"


def test_older_scripts_passing_accept_drops_still_parse() -> None:
    """--accept-drops is hidden and ignored on every command that took it."""
    from daimon.adapters.cli.commands import agents

    for command in (
        agents.agents_create_command,
        agents.agents_update_command,
        agents.agents_backend_set_command,
        agents.agents_backend_settings_command,
    ):
        default = inspect.signature(command).parameters["_accept_drops"].default
        hint = typing.get_type_hints(command, include_extras=True)["_accept_drops"]
        assert default is None, f"{command.__name__} needs no value"
        assert agents.IGNORED_ACCEPT_DROPS in hint.__metadata__, command.__name__
    assert agents.IGNORED_ACCEPT_DROPS.hidden, "the flag is out of the help"
    assert "accept_drops" not in inspect.signature(agents.agents_backend_change).parameters


def test_an_older_script_passing_accept_drops_runs_the_switch_unchanged(monkeypatch) -> None:
    """The command runs with --accept-drops and the value reaches nothing."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    from daimon.adapters.cli.commands import agents
    from daimon.adapters.cli.main import app
    from typer.testing import CliRunner

    seen: list[dict[str, object]] = []

    @asynccontextmanager
    async def runtime(_settings):
        yield SimpleNamespace()

    async def change(**kwargs):
        seen.append(kwargs)

    monkeypatch.setattr(agents, "load_settings", lambda: SimpleNamespace())
    monkeypatch.setattr(agents.channel_backend, "backend_selection_enabled", lambda _turn: True)
    monkeypatch.setattr(agents, "build_runtime", runtime)
    monkeypatch.setattr(agents, "agents_backend_change", change)
    result = CliRunner().invoke(
        app, ["agents", "backend", "set", "Research", "openai", "--yes", "--accept-drops", "x"]
    )
    assert result.exit_code == 0, result.output
    assert len(seen) == 1, "the switch ran once"
    assert "x" not in seen[0].values(), "the flag's value reaches nothing"
    assert not any("drop" in key for key in seen[0]), "the change takes no drops argument"


@pytest.mark.parametrize("backend", ["openai", "gemini"])
async def test_actual_source_gets_and_its_losses_reach_the_readback(operator, backend):
    rt, tenant, agent, _, requests = operator
    output = StringIO()
    await agents_backend_change(
        rt=rt,
        console=Console(file=output, width=240),
        name="Research",
        backend=backend,
        yes=True,
        as_json=True,
    )
    result = json.loads(output.getvalue())
    assert result["preview"]["declared_drops"] == ["memory", "sandbox"]
    revision = await revisions(operator)
    assert revision.backend == backend, "the switch was written"
    async with rt.sessionmaker() as db:
        rows = await security_audit.list_events(db, tenant_id=tenant.id, tool_name="agent_backend")
    assert rows[-1].reason == "completed; declared_drops=memory,sandbox"
    assert sum(r.url.path == f"/v1/agents/{agent.id}" for r in requests) >= 4
    assert all(r.method == "GET" for r in requests)


@pytest.mark.parametrize("backend", ["openai", "gemini"])
@pytest.mark.parametrize("dry_run", [False, True])
async def test_public_cli_can_switch_a_named_nondefault_agent_without_rerouting(
    operator, backend, dry_run
):
    from daimon.core.scope import ScopeContext
    from daimon.core.stores.scoped_config_read import resolve

    rt, tenant, _, _, requests = operator
    rt = replace(
        rt,
        deployment_default=rt.deployment_default.model_copy(update={"agent_name": "OtherDefault"}),
    )
    changed = (rt, *operator[1:])
    output = StringIO()
    await agents_backend_change(
        rt=rt,
        console=Console(file=output, width=240),
        name="Research",
        backend=backend,
        yes=not dry_run,
        as_json=True,
        dry_run=dry_run,
    )
    result = json.loads(output.getvalue())
    preview = result if dry_run else result["preview"]
    assert preview["declared_drops"] == ["memory", "sandbox"]
    current = await revisions(changed)
    if dry_run:
        assert current is None
    else:
        assert current.backend == backend, "the switch was written"
    async with rt.sessionmaker() as db:
        config = await resolve(
            db,
            context=ScopeContext(tenant_id=tenant.id, platform="cli"),
            default=rt.deployment_default,
        )
    assert config.agent_name == "OtherDefault" and config.configuration_target_name is None
    assert all(request.method == "GET" for request in requests)


async def test_nonexplicit_capture_still_requires_the_resolved_responder(operator):
    from daimon.core.channel_backend import AgentBackendRefused

    rt, *_ = operator
    rt = replace(
        rt,
        deployment_default=rt.deployment_default.model_copy(update={"agent_name": "OtherDefault"}),
    )
    with pytest.raises(AgentBackendRefused, match="source unavailable"):
        await capture((rt, *operator[1:]))
    assert await revisions(operator) is None


@pytest.mark.parametrize("fault", ["wrong_name", "chat", "bound_channel", "bound_thread", "dm"])
async def test_explicit_cli_target_cannot_override_a_chat_or_mismatched_target(operator, fault):
    from daimon.core.channel_backend import AgentBackendRefused
    from daimon.core.scope import ScopeContext
    from daimon.core.stores.identity import get_or_create_cli_principal

    rt, tenant, *_ = operator
    async with rt.sessionmaker() as db:
        principal = await get_or_create_cli_principal(db, tenant_id=tenant.id, os_user="operator")
    context = ScopeContext(
        tenant_id=tenant.id,
        account_id=principal.account_id,
        platform="discord" if fault == "chat" else "cli",
        channel_id="bound" if fault == "bound_channel" else None,
        thread_id="bound" if fault == "bound_thread" else None,
    )
    with pytest.raises(AgentBackendRefused, match="source unavailable"):
        await capture(
            operator,
            context=context,
            explicit_target_name="OtherDefault" if fault == "wrong_name" else "Research",
            is_dm=fault == "dm",
        )
    assert await revisions(operator) is None


@pytest.mark.parametrize("operator", ["discord"], indirect=True)
@pytest.mark.parametrize("binding", ["valid", "wrong_name", "wrong_id"])
async def test_nonexplicit_chat_capture_keeps_the_stored_configuration_target_pair(
    operator, binding
):
    from daimon.core.authz import Place
    from daimon.core.channel_backend import AgentBackendRefused
    from daimon.core.scope import ScopeContext
    from daimon.core.stores.thread_agent_bindings import create_binding

    rt, tenant, native, *_ = operator
    async with rt.sessionmaker.begin() as db:
        principal = await get_or_create_cli_principal(db, tenant_id=tenant.id, os_user="operator")
        await create_binding(
            db,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="parent",
            thread_id="thread",
            responder_ma_agent_id="other-responder",
            responder_name="OtherDefault",
            configuration_target_name="OtherTarget" if binding == "wrong_name" else "Research",
            configuration_target_ma_agent_id="other-target" if binding == "wrong_id" else native.id,
        )
    options = dict(
        context=ScopeContext(
            tenant_id=tenant.id,
            account_id=principal.account_id,
            platform="discord",
            channel_id="parent",
            thread_id="thread",
        ),
        place=Place(channel_id="thread", parent_channel_id="parent"),
    )
    if binding == "valid":
        assert (await capture(operator, **options)).name == "Research"
    else:
        with pytest.raises(AgentBackendRefused, match="source unavailable"):
            await capture(operator, **options)
    assert await revisions(operator) is None


async def test_dry_run_returns_before_confirmation_and_writer_even_with_yes(operator):
    text = await run(operator, dry_run=True)
    assert "Won't be available on openai: memory, sandbox" in text
    assert await revisions(operator) is None


async def test_json_dry_run_needs_no_yes(operator):
    rt, *_ = operator
    output = StringIO()
    await agents_backend_change(
        rt=rt,
        console=Console(file=output),
        name="Research",
        backend="openai",
        yes=False,
        as_json=True,
        dry_run=True,
    )
    assert json.loads(output.getvalue())["declared_drops"] == ["memory", "sandbox"]
    assert await revisions(operator) is None


async def test_a_source_edited_while_confirming_still_switches(operator, monkeypatch):
    """The write reads the source again: an edit made meanwhile switches with it."""
    from daimon.adapters.cli.commands import agents

    def changed(*args, **kwargs):
        operator[2].system = "Changed instructions, with the same capability categories"

    monkeypatch.setattr(agents, "confirm_or_abort", changed)
    await run(operator)
    revision = await revisions(operator)
    assert revision.backend == "openai", "the switch applies over the edit"
    assert await audited(operator) == "completed; declared_drops=memory,sandbox", (
        "the same parts are off"
    )
    assert all(r.method == "GET" for r in operator[-1])


async def test_cancelled_confirmation_does_not_change_the_setting(operator, monkeypatch):
    from daimon.adapters.cli.commands import agents

    def cancelled(*args, **kwargs):
        raise typer.Abort()

    monkeypatch.setattr(agents, "confirm_or_abort", cancelled)
    with pytest.raises(typer.Abort):
        await run(operator)
    assert await revisions(operator) is None


@pytest.mark.parametrize("dry_run", [False, True])
async def test_first_switch_revert_restores_default_or_only_previews_it(
    operator, monkeypatch, dry_run
):
    from daimon.adapters.cli.commands import agents

    rt, tenant, *_ = operator
    await run(operator)
    before = await revisions(operator)
    assert before.local == 1 and before.previous_local is None
    async with rt.sessionmaker() as db:
        audit_before = await security_audit.list_events(
            db, tenant_id=tenant.id, tool_name="agent_backend"
        )
    if dry_run:

        def unexpected_confirmation(*args, **kwargs):
            pytest.fail("A revert dry-run must return before confirmation")

        monkeypatch.setattr(agents, "confirm_or_abort", unexpected_confirmation)
    output = StringIO()
    await agents_backend_change(
        rt=rt,
        console=Console(file=output, width=240),
        name="Research",
        backend=None,
        yes=not dry_run,
        as_json=True,
        revert=True,
        dry_run=dry_run,
    )
    result = json.loads(output.getvalue())
    restored = await revisions(operator)
    async with rt.sessionmaker() as db:
        audit_after = await security_audit.list_events(
            db, tenant_id=tenant.id, tool_name="agent_backend"
        )
    if dry_run:
        assert result["target_backend"] == "anthropic"
        assert restored == before and audit_after == audit_before
    else:
        assert result["backend"] is None and result["revision"] == before.local + 1
        assert restored.backend is None and restored.previous_local == before.local
        assert len(audit_after) == len(audit_before) + 1
    assert all(request.method == "GET" for request in operator[-1])


async def test_first_switch_revert_applies_over_a_source_edit(operator, monkeypatch):
    """A source edited while a revert is confirmed reverts all the same."""
    from daimon.adapters.cli.commands import agents

    rt, _, native, *_ = operator
    await run(operator)
    before = await revisions(operator)

    def changed(*args, **kwargs):
        native.system = "Source changed while confirming the first revert"

    monkeypatch.setattr(agents, "confirm_or_abort", changed)
    await agents_backend_change(
        rt=rt,
        console=Console(file=StringIO()),
        name="Research",
        backend=None,
        yes=True,
        as_json=False,
        revert=True,
    )
    restored = await revisions(operator)
    assert restored.local == before.local + 1, "the revert was written"
    assert restored.backend is None, "back on Claude"


async def test_first_switch_revert_keeps_owner_revision_cas(operator, monkeypatch):
    from daimon.core.channel_backend import AgentBackendRefused, AgentBackendService

    rt, *_ = operator
    await run(operator)
    before = await revisions(operator)
    original = AgentBackendService.revert

    async def concurrent_clear(self, agent, actor, **options):
        await self.clear_backend(
            agent,
            options["expected_revision"],
            actor,
        )
        return await original(self, agent, actor, **options)

    monkeypatch.setattr(AgentBackendService, "revert", concurrent_clear)
    with pytest.raises(AgentBackendRefused, match="stale revision"):
        await agents_backend_change(
            rt=rt,
            console=Console(file=StringIO()),
            name="Research",
            backend=None,
            yes=True,
            as_json=False,
            revert=True,
        )
    raced = await revisions(operator)
    assert raced.local == before.local + 1 and raced.backend is None


async def test_revert_refuses_an_explicitly_referenced_missing_revision(operator, monkeypatch):
    from daimon.core.channel_backend import AgentBackendRefused, AgentBackendService

    rt, *_ = operator
    await run(operator)
    await agents_backend_change(
        rt=rt,
        console=Console(file=StringIO()),
        name="Research",
        backend="gemini",
        yes=True,
        as_json=False,
    )
    before = await revisions(operator)
    assert before.previous_local is not None

    async def missing(self, agent, local):
        assert local == before.previous_local
        return None

    monkeypatch.setattr(AgentBackendService, "revision", missing)
    with pytest.raises(AgentBackendRefused, match="no previous revision"):
        await agents_backend_change(
            rt=rt,
            console=Console(file=StringIO()),
            name="Research",
            backend=None,
            yes=True,
            as_json=False,
            revert=True,
        )
    assert await revisions(operator) == before


async def test_revert_restores_the_real_previous_setting_through_the_owner(operator):
    rt, *_ = operator
    await run(operator)
    await agents_backend_change(
        rt=rt,
        console=Console(file=StringIO()),
        name="Research",
        backend="gemini",
        yes=True,
        as_json=False,
    )
    before = await revisions(operator)
    await agents_backend_change(
        rt=rt,
        console=Console(file=StringIO()),
        name="Research",
        backend=None,
        yes=True,
        as_json=False,
        revert=True,
    )
    restored = await revisions(operator)
    assert restored.backend == "openai" and restored.local == before.local + 1
    assert restored.previous_local == before.local
    assert await audited(operator) == "completed; declared_drops=memory,sandbox", (
        "OpenAI's losses again"
    )


async def test_missing_history_refuses_and_a_drifted_source_still_reverts(operator):
    from daimon.core.channel_backend import AgentBackendRefused

    rt, _, native, *_ = operator
    with pytest.raises(AgentBackendRefused, match="no previous revision"):
        await agents_backend_change(
            rt=rt,
            console=Console(file=StringIO()),
            name="Research",
            backend=None,
            yes=True,
            as_json=False,
            revert=True,
        )
    await run(operator)
    await agents_backend_change(
        rt=rt,
        console=Console(file=StringIO()),
        name="Research",
        backend="gemini",
        yes=True,
        as_json=False,
    )
    before = await revisions(operator)
    native.system = "The source changed since the first switch"
    await agents_backend_change(
        rt=rt,
        console=Console(file=StringIO()),
        name="Research",
        backend=None,
        yes=True,
        as_json=False,
        revert=True,
    )
    restored = await revisions(operator)
    assert (restored.backend, restored.local) == ("openai", before.local + 1), "reverted"


async def capture(operator, **changes):
    from daimon.core.authz import Place
    from daimon.core.scope import ScopeContext
    from daimon.core.turn.admission import capture_backend_source
    from daimon.core.turn.deps import build_turn_deps

    rt, tenant, *_ = operator
    async with rt.sessionmaker() as db:
        principal = await get_or_create_cli_principal(db, tenant_id=tenant.id, os_user="operator")
    source = await load_backend_agent(
        rt.anthropic, rt.sessionmaker, tenant_id=tenant.id, agent_name="Research"
    )
    deps = build_turn_deps(
        rt.settings,
        rt.anthropic,
        rt.sessionmaker,
        deployment_default=rt.deployment_default,
        resolver_cache=rt.resolver_cache,
        billing_config=None,
    )
    args = dict(
        context=ScopeContext(tenant_id=tenant.id, account_id=principal.account_id, platform="cli"),
        subject=Subject(is_admin=True, operator=True),
        place=Place(),
        is_dm=False,
        slack_turn_context_id=None,
        private_dm_id=None,
        external_user_id=principal.os_user,
    )
    args.update(changes)
    return await capture_backend_source(deps, source, **args)


@pytest.mark.parametrize("private", ["slack_turn_context_id", "private_dm_id"])
async def test_a_private_caller_context_rides_the_credential_not_the_source(operator, private):
    """A provider host signs the caller's private context onto its turn credential, so
    the capture holds no opaque source resource and the preview drops what it would without."""
    import uuid

    from daimon.core.caller_resources import CALLER_RESOURCES_ID
    from daimon.core.turn.runtime_manifest import preview_source_drops
    from mux.contracts.ids import ModelRef
    from mux.errors import UnsupportedCapability

    def outcome(source):
        try:
            return preview_source_drops(source, ModelRef(provider="openai", id="gpt-6-luna"))
        except UnsupportedCapability as refused:
            return sorted(refused.missing)

    baseline = await capture(operator)
    captured = await capture(
        operator, **{private: uuid.uuid4() if private == "slack_turn_context_id" else "owned-dm"}
    )
    assert not any(r.id == CALLER_RESOURCES_ID for r in captured.resource_requirements), (
        "a credential-carried context is no native source resource"
    )
    assert captured.resource_requirements == baseline.resource_requirements, (
        "the private context adds no source obligation"
    )
    assert outcome(captured) == outcome(baseline), "the preview is the same as without it"


@pytest.mark.parametrize("missing", ["target", "environment"])
async def test_unknown_target_or_environment_refuses_without_default_provisioning(
    operator, missing
):
    from daimon.core.channel_backend import AgentBackendRefused

    rt, *_ = operator
    if missing == "target":
        with pytest.raises(AgentBackendRefused, match="agent not found"):
            await agents_backend_change(
                rt=rt,
                console=Console(file=StringIO()),
                name="Unknown",
                backend="openai",
                yes=True,
                as_json=False,
            )
    else:
        settings = rt.deployment_default.model_copy(update={"environment_name": "Unknown"})
        changed = (replace(rt, deployment_default=settings), *operator[1:])
        with pytest.raises(AgentBackendRefused, match="source unavailable"):
            await run(changed)
    assert await revisions(operator) is None
    assert all(r.method == "GET" for r in operator[-1])


async def test_unresolved_host_place_and_foreign_account_are_typed_refusals(operator):
    import uuid

    from daimon.core.authz import Place
    from daimon.core.channel_backend import AgentBackendRefused
    from daimon.core.scope import ScopeContext

    with pytest.raises(AgentBackendRefused, match="source unavailable"):
        await capture(operator, place=Place(category_unresolved=True))
    with pytest.raises(AgentBackendRefused, match="source unavailable"):
        await capture(
            operator,
            context=ScopeContext(tenant_id=operator[1].id, account_id=uuid.uuid4(), platform="cli"),
        )
    assert await revisions(operator) is None


async def test_flag_off_refuses_before_source_or_dependency_construction(operator):
    from daimon.core.config import TurnSettings
    from daimon.core.errors import StoreError

    rt, *rest = operator
    stopped = TurnSettings(channel_backends=False, agent_backends=False)
    rt = replace(rt, settings=rt.settings.model_copy(update={"turn": stopped}))
    operator[-1].clear()
    with pytest.raises(StoreError, match="disabled"):
        await run((rt, *rest))
    assert not operator[-1]


async def test_real_encrypted_key_is_lost_only_when_declared_without_any_secret_read(
    operator, monkeypatch
):
    from cryptography.fernet import Fernet
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores import agent_files

    rt, tenant, native, *_ = operator
    async with rt.sessionmaker.begin() as db:
        db.info["crypto_keys"] = (Fernet.generate_key().decode(),)
        await agent_files.put_agent_file(
            db,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=native.id),
            key="OWNED_API_KEY",
            content="offline-owned-credential",
            set_by_account_id=None,
        )

    async def forbidden_read(*args, **kwargs):
        pytest.fail("A switch preview must not resolve a secret")

    monkeypatch.setattr(agent_files, "get_agent_file", forbidden_read)
    # The saved key is a declared `credentials` loss: off on OpenAI, never read.
    await run(operator)
    assert "credentials" in await audited(operator), "the key is off"


@pytest.mark.parametrize(
    "fault",
    [
        "timeout",
        "not_found",
        "foreign_environment",
        "archived",
        "foreign_agent",
        "renamed_agent",
        "archived_agent",
    ],
)
async def test_actual_sdk_unreadable_or_foreign_source_is_a_typed_refusal(operator, fault):
    import uuid

    from daimon.core.channel_backend import AgentBackendRefused

    rt, _, agent, environment, requests = operator

    def broken(request):
        if request.url.path == f"/v1/agents/{agent.id}" and fault == "timeout":
            raise httpx.ReadTimeout("offline timeout", request=request)
        if request.url.path == f"/v1/agents/{agent.id}" and fault == "not_found":
            return httpx.Response(
                404,
                json={"type": "error", "error": {"type": "not_found_error", "message": "missing"}},
            )
        if request.url.path == f"/v1/environments/{environment.id}":
            data = environment.model_dump(mode="json")
            if fault == "foreign_environment":
                data["metadata"]["daimon_tenant"] = str(uuid.uuid4())
            elif fault == "archived":
                data["archived_at"] = "2026-10-14T00:00:00Z"
            return httpx.Response(200, json=data)
        if request.url.path == "/v1/agents":
            return list_response([agent.model_dump(mode="json")])
        if request.url.path == "/v1/environments":
            return list_response([environment.model_dump(mode="json")])
        if request.url.path == f"/v1/agents/{agent.id}":
            data = agent.model_dump(mode="json")
            if fault == "foreign_agent":
                data["metadata"]["daimon_tenant"] = str(uuid.uuid4())
            elif fault == "renamed_agent":
                data["metadata"]["daimon_name"] = "OtherDefault"
            elif fault == "archived_agent":
                data["archived_at"] = "2026-10-14T00:00:00Z"
            return httpx.Response(200, json=data)
        pytest.fail("Unexpected request")

    async with build_fake_anthropic(broken) as client:
        changed = (replace(rt, anthropic=client), *operator[1:])
        reason = (
            "agent not found"
            if fault in ("renamed_agent", "archived_agent")
            else "source unavailable"
        )
        with pytest.raises(AgentBackendRefused, match=reason):
            await run(changed)
    assert await revisions(operator) is None


@pytest.mark.parametrize("field", ["tenant_id", "agent_id"])
async def test_public_cli_refuses_a_captured_identity_mismatch(operator, monkeypatch, field):
    import uuid

    from daimon.core.channel_backend import AgentBackendRefused
    from daimon.core.turn import runtime_manifest

    original = runtime_manifest.capture_preparation_source

    async def mismatched(*args, **kwargs):
        captured = await original(*args, **kwargs)
        return captured.model_copy(update={field: uuid.uuid4()})

    monkeypatch.setattr(runtime_manifest, "capture_preparation_source", mismatched)
    with pytest.raises(AgentBackendRefused, match="source unavailable"):
        await run(operator)
    assert await revisions(operator) is None


@pytest.mark.parametrize("operator", ["discord"], indirect=True)
async def test_cli_guild_selection_uses_its_real_local_operator_principal(operator):
    from daimon.adapters.cli.tenant import TenantSelector

    rt, tenant, *_ = operator
    # An explicit tenant selection exercises the same CLI-principal convention;
    # it must not create or promote a Discord platform principal.
    await run(operator, selector=TenantSelector(guild_id="2001"))
    assert await audited(operator) == "completed; declared_drops=memory,sandbox", (
        "switched as the operator"
    )


async def test_default_denial_observation_keeps_the_real_external_user_id(operator):
    from datetime import UTC, datetime

    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.stores import access_policy
    from daimon.core.stores.domain import Role
    from daimon.core.turn.deps import build_turn_deps
    from daimon.core.turn.errors import AdmissionDenied

    rt, tenant, *_ = operator
    async with rt.sessionmaker.begin() as db:
        await access_policy.set_access_policy(
            db, tenant_id=tenant.id, policy=TenantAccessPolicy(invoker_user_ids=("allowed-human",))
        )
    deps = build_turn_deps(
        rt.settings,
        rt.anthropic,
        rt.sessionmaker,
        deployment_default=rt.deployment_default,
        resolver_cache=rt.resolver_cache,
        billing_config=None,
    )
    deps = replace(deps, channel_backends=False, agent_backends=False)
    decisions = []
    operator[-1].clear()
    with pytest.raises(AdmissionDenied):
        await admit_chat(
            deps,
            tenant,
            external_user_id="denied-human",
            channel_id="900",
            now=datetime.now(UTC),
            role=Role.USER,
            observer=decisions.append,
        )
    assert len(decisions) == 1 and decisions[0].external_user_id == "denied-human"
    assert decisions[0].reason == "invoker_not_allowed"
    assert not operator[-1]


async def test_missing_actual_cli_observation_label_is_a_typed_refusal(operator):
    from daimon.core.channel_backend import AgentBackendRefused

    with pytest.raises(AgentBackendRefused, match="source unavailable"):
        await capture(operator, external_user_id=None)
    assert await revisions(operator) is None


def test_disabled_revert_command_refuses_before_runtime_construction(monkeypatch):
    import asyncio
    from types import SimpleNamespace

    import click
    from daimon.adapters.cli.commands import agents
    from daimon.core.config import TurnSettings
    from daimon.core.errors import StoreError

    stopped = TurnSettings(channel_backends=False, agent_backends=False)
    monkeypatch.setattr(agents, "load_settings", lambda: SimpleNamespace(turn=stopped))

    def forbidden_runtime(*args, **kwargs):
        pytest.fail("A disabled new command must not construct a runtime")

    monkeypatch.setattr(agents, "build_runtime", forbidden_runtime)
    monkeypatch.setattr(agents, "run_cli", lambda work, **kwargs: asyncio.run(work))
    with pytest.raises(StoreError, match="disabled"):
        agents.agents_backend_revert_command(typer.Context(click.Command("backend")), "Research")


@pytest.mark.parametrize("backend", ["openai", "gemini"])
async def test_recorded_portable_model_controls_are_shown_and_switched_off(operator, backend):
    from anthropic.types.beta import BetaManagedAgentsModelConfig

    rt, _, agent, _, _ = operator
    agent.model = BetaManagedAgentsModelConfig.model_validate(
        {"id": "claude-haiku-5-5", "speed": "fast", "effort": {"type": "medium"}}
    )
    text = await run(operator, dry_run=True)
    assert "Won't be available on openai: fast_mode, memory, sandbox" in text
    output = StringIO()
    await agents_backend_change(
        rt=rt,
        console=Console(file=output, width=240),
        name="Research",
        backend=backend,
        yes=True,
        as_json=True,
    )
    result = json.loads(output.getvalue())
    lost = ["fast_mode", "memory", "sandbox"]
    if backend == "gemini":
        lost = ["effort_setting", *lost]
    assert result["preview"]["declared_drops"] == lost
    assert await audited(operator) == f"completed; declared_drops={','.join(lost)}"


async def test_native_no_drop_switch_records_no_losses(operator):
    from anthropic.types.beta import BetaManagedAgentsModelConfig

    rt, _, agent, _, requests = operator
    agent.model = BetaManagedAgentsModelConfig.model_validate(
        {"id": "claude-haiku-5-5", "speed": "standard", "effort": {"type": "medium"}}
    )
    output = StringIO()
    await agents_backend_change(
        rt=rt,
        console=Console(file=output, width=240),
        name="Research",
        backend="anthropic",
        yes=True,
        as_json=True,
    )
    assert "declared_drops" not in json.loads(output.getvalue())["preview"], "nothing is off"
    revision = await revisions(operator)
    assert revision.backend == "anthropic"
    assert await audited(operator) == "completed", "no losses audited"
    assert all(request.method == "GET" for request in requests)


async def test_revert_restores_the_previous_model(operator):
    rt, *_ = operator

    async def change(**options):
        output = StringIO()
        await agents_backend_change(
            rt=rt,
            console=Console(file=output, width=240),
            name="Research",
            yes=True,
            as_json=True,
            **options,
        )
        return json.loads(output.getvalue())

    carbon = await change(backend="gemini", model="gemini-4-carbon")
    assert carbon["model"] == "gemini-4-carbon"
    assert carbon["preview"]["target_model"] == "gemini-4-carbon"
    await change(backend="openai")
    reverted = await change(backend=None, revert=True)
    # The revert's preview is the previous model's.
    assert reverted["preview"]["target_model"] == "gemini-4-carbon"
    restored = await revisions(operator)
    assert (restored.backend, restored.model) == ("gemini", "gemini-4-carbon")


@pytest.mark.parametrize(
    "options",
    [
        {"backend": None, "model": "gemini-4-carbon"},
        {"backend": None, "model": "gemini-4-carbon", "revert": True},
        {"backend": "gemini", "model": "gemini-3.5-flash-lite"},
        {"backend": "gemini", "model": "gemini-4-argon"},  # retired
        {"backend": "openai", "model": "gemini-4-carbon"},
    ],
)
async def test_model_is_refused_where_it_does_not_apply(operator, options):
    rt, *_ = operator
    with pytest.raises(typer.BadParameter, match="--model"):
        await agents_backend_change(
            rt=rt,
            console=Console(file=StringIO()),
            name="Research",
            yes=True,
            as_json=False,
            **options,
        )
    assert await revisions(operator) is None


async def test_agent_settings_are_previewed_written_and_reverted(operator):
    from daimon.core.channel_backend import AgentSettings
    from mux.contracts.config import CapabilityRequirement

    rt, *_ = operator
    output = StringIO()
    await agents_backend_change(
        rt=rt,
        console=Console(file=output, width=240),
        name="Research",
        backend=None,
        yes=True,
        as_json=False,
        settings=AgentSettings(thread_mode="shared"),
    )
    assert 'Agent settings: {"thread_mode": "shared"}' in output.getvalue()
    shared = await revisions(operator)
    assert shared.backend is None and shared.thread_mode == "shared"
    await agents_backend_change(
        rt=rt,
        console=Console(file=StringIO()),
        name="Research",
        backend=None,
        yes=True,
        as_json=False,
        settings=AgentSettings(),
    )
    await run(operator)
    # On OpenAI a settings change applies like a switch: nothing to accept.
    needs = AgentSettings(requires={"tool_loop": CapabilityRequirement(level="required")})
    await agents_backend_change(
        rt=rt,
        console=Console(file=StringIO()),
        name="Research",
        backend=None,
        yes=True,
        as_json=False,
        settings=needs,
    )
    required = await revisions(operator)
    assert required.backend == "openai" and required.requires == needs.requires
    await agents_backend_change(
        rt=rt,
        console=Console(file=StringIO()),
        name="Research",
        backend=None,
        yes=True,
        as_json=False,
        revert=True,
    )
    reverted = await revisions(operator)
    assert reverted.backend == "openai" and reverted.requires is None


async def test_the_operator_assigns_shows_and_clears_an_owner(operator):
    from daimon.adapters.cli.commands.agents import agents_owner
    from daimon.core.agent_ownership import agent_owner
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.testing.factories import make_account, make_platform_principal

    rt, tenant, agent, *_ = operator
    async with rt.sessionmaker.begin() as db:
        person = await make_account(db, tenant=tenant)
        await make_platform_principal(
            db, tenant=tenant, account=person, platform="discord", external_id="42"
        )
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
    output = StringIO()
    console = Console(file=output, width=240)
    await agents_owner(rt=rt, console=console, name="Research")
    assert "no owner (admins only)" in output.getvalue()
    with pytest.raises(typer.BadParameter):
        await agents_owner(rt=rt, console=console, name="Research", change="set", user="42")
    await agents_owner(
        rt=rt,
        console=console,
        name="Research",
        change="set",
        platform="discord",
        user="42",
        yes=True,
    )
    assert await agent_owner(rt.sessionmaker, tenant_id=tenant.id, agent_id=agent_id) == person.id
    await agents_owner(rt=rt, console=console, name="Research", change="clear", yes=True)
    assert await agent_owner(rt.sessionmaker, tenant_id=tenant.id, agent_id=agent_id) is None
    async with rt.sessionmaker() as db:
        rows = await security_audit.list_events(db, tenant_id=tenant.id, tool_name="agent_owner")
    assert sorted(row.operation for row in rows) == ["assign", "clear"]


async def test_an_agent_whose_owner_left_does_not_read_as_one_that_never_had_an_owner(operator):
    from daimon.adapters.cli.commands.agents import agents_owner
    from daimon.core.agent_ownership import assign_agent_owner
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores.accounts import delete_account
    from daimon.testing.factories import make_account

    rt, tenant, agent, *_ = operator
    async with rt.sessionmaker.begin() as db:
        person = await make_account(db, tenant=tenant)
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
    await assign_agent_owner(
        rt.sessionmaker,
        tenant_id=tenant.id,
        agent_id=agent_id,
        owner_account_id=person.id,
        by_account_id=None,
    )
    async with rt.sessionmaker.begin() as db:
        await delete_account(db, account_id=person.id)
    output = StringIO()
    await agents_owner(rt=rt, console=Console(file=output, width=240), name="Research")
    shown = output.getvalue()
    assert "its owner's account is gone. Set a new owner." in shown, shown
    assert "admins only" not in shown, "an agent whose owner left is not the admins' own"


async def test_the_operator_adds_shows_and_removes_a_co_owner(operator):
    from daimon.adapters.cli.commands.agents import agents_owner
    from daimon.core.agent_ownership import agent_co_owners, owns_agent
    from daimon.core.errors import StoreError
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.testing.factories import (
        make_account,
        make_platform_principal,
        mark_principal_foreign,
    )

    rt, tenant, agent, *_ = operator
    async with rt.sessionmaker.begin() as db:
        primary = await make_account(db, tenant=tenant)
        await make_platform_principal(
            db, tenant=tenant, account=primary, platform="discord", external_id="41"
        )
        co_owner = await make_account(db, tenant=tenant)
        await make_platform_principal(
            db, tenant=tenant, account=co_owner, platform="discord", external_id="42"
        )
        outsider = await make_account(db, tenant=tenant)
        await make_platform_principal(
            db, tenant=tenant, account=outsider, platform="discord", external_id="43"
        )
        await mark_principal_foreign(db, account_id=outsider.id)
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
    output = StringIO()
    console = Console(file=output, width=240)
    await agents_owner(
        rt=rt, console=console, name="Research", change="set", account=str(primary.id), yes=True
    )
    await agents_owner(
        rt=rt,
        console=console,
        name="Research",
        change="add",
        platform="discord",
        user="42",
        yes=True,
    )
    assert await agent_co_owners(rt.sessionmaker, tenant_id=tenant.id, agent_id=agent_id) == [
        co_owner.id
    ]
    async with rt.sessionmaker() as db:
        assert await owns_agent(
            db, tenant_id=tenant.id, ma_agent_id=agent.id, account_id=co_owner.id
        )
    output.truncate(0)
    output.seek(0)
    await agents_owner(rt=rt, console=console, name="Research")
    shown = output.getvalue()
    assert f"owner {primary.id}" in shown and f"co-owner {co_owner.id}" in shown
    with pytest.raises(StoreError, match="another organisation"):
        await agents_owner(
            rt=rt,
            console=console,
            name="Research",
            change="add",
            platform="discord",
            user="43",
            yes=True,
        )
    await agents_owner(
        rt=rt,
        console=console,
        name="Research",
        change="remove",
        platform="discord",
        user="42",
        yes=True,
    )
    assert await agent_co_owners(rt.sessionmaker, tenant_id=tenant.id, agent_id=agent_id) == []
    async with rt.sessionmaker() as db:
        rows = await security_audit.list_events(db, tenant_id=tenant.id, tool_name="agent_owner")
    # Each co-owner change writes the operator's row and one keyed by the co-owner.
    assert sorted(row.operation for row in rows) == [
        "add_co_owner",
        "add_co_owner",
        "assign",
        "remove_co_owner",
        "remove_co_owner",
    ]


async def test_hosts_named_on_the_command_line_hold_the_agent(operator):
    """The names become the agent's rule, a plain switch keeps it, and 'any' lifts it."""
    rt, tenant, *_ = operator
    acme = {"slug": "acme-ai", "name": "Acme", "no_retention": True}
    async with rt.sessionmaker.begin() as db:
        await offer_hosted_models(db, tenant.id, {"gateway/a": [acme], "gateway/b": [acme]})
        principal = await get_or_create_cli_principal(db, tenant_id=tenant.id, os_user="operator")
    service = make_backend_service(rt.sessionmaker, rt.settings.turn, capture_source=NO_CAPTURE)
    policy = await service.tenant_policy(tenant.id)
    actor = BackendActor(tenant.id, principal.account_id, Subject(is_admin=True, operator=True))
    await service.set_tenant_allowlist(
        tenant.id, ("anthropic", "selfhosted"), policy.revision, actor
    )

    said = await run(operator, "selfhosted", hosts=["Acme"], hosts_keep_no_data=True)
    assert "Who may run it: only Acme, while they keep no data" in said
    rule = HostRule(no_retention=True, only=("acme-ai",))
    assert (await revisions(operator)).hosts == rule
    await run(operator, "selfhosted", model="gateway/b")
    kept = await revisions(operator)
    assert (kept.model, kept.hosts) == ("gateway/b", rule), "a switch keeps the rule"
    with pytest.raises(typer.BadParameter, match="Pick from: Acme"):
        await run(operator, "selfhosted", hosts=["nobody"])
    await run(operator, "selfhosted", hosts=["any"])
    assert (await revisions(operator)).hosts is None
