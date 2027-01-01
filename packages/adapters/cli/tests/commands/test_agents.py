from __future__ import annotations

import asyncio
import datetime as dt
import json
import re
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock

import httpx
import pytest
import typer
from anthropic import APIStatusError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from anthropic.types.beta.beta_managed_agents_always_allow_policy import (
    BetaManagedAgentsAlwaysAllowPolicy,
)
from anthropic.types.beta.beta_managed_agents_mcp_server_url_definition import (
    BetaManagedAgentsMCPServerURLDefinition,
)
from anthropic.types.beta.beta_managed_agents_mcp_toolset import BetaManagedAgentsMCPToolset
from anthropic.types.beta.beta_managed_agents_mcp_toolset_default_config import (
    BetaManagedAgentsMCPToolsetDefaultConfig,
)
from anthropic.types.beta.beta_managed_agents_model_config import BetaManagedAgentsModelConfig
from daimon.adapters.cli import main as main_mod
from daimon.adapters.cli.commands import agents as agents_cmd
from daimon.adapters.cli.commands.agents import (
    agents_archive,
    agents_bind_google,
    agents_convert,
    agents_create,
    agents_fork,
    agents_get,
    agents_list,
    agents_rename,
    agents_update,
)
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import FACE_WAIT_S, CliRuntime
from daimon.adapters.cli.tenant import TenantSelector
from daimon.core import agent_fork, agent_identity, agent_lifecycle, channel_backend
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.agent_lifecycle import AgentDiscardFailedError
from daimon.core.agent_rename import AgentRenameRefused
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.config import McpIdentitySettings, Settings, SignedIdentityServer
from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED, build_metadata
from daimon.core.defaults.owned import owned_scope
from daimon.core.defaults.provisioning import derive_guild_account_uuid
from daimon.core.errors import AgentNameReserved, DaimonError, SpecError, StoreError
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.scope import ChannelScopeRef, DeploymentDefault
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.agent_google_binding import get_agent_google_binding
from daimon.core.stores.agent_tool_rules import get_rule
from daimon.core.stores.connections import create_connection
from daimon.core.stores.identity import get_or_create_cli_principal
from daimon.core.stores.scoped_config_read import get_scope
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_account, make_routine, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.room_spaces import save_space_agents, save_unreadable_policy
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    build_stub_anthropic,
    list_response,
    make_archive_agent_handler,
    make_fake_ma_handler,
)
from rich.console import Console
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from typer.testing import CliRunner

from ..harness import build_cli_runtime

# These tests create their tenant explicitly as cli:local (the tenant
# discover_tenant derives for the CLI) and tag MA resources against it, so they
# opt out of the conftest db_session_factory autoseed to avoid a duplicate.
pytestmark = pytest.mark.no_cli_local_seed


class _FakeCli:
    local_user = "testuser"


class _FakeMcp:
    public_url = None


class _FakeSettings:
    cli = _FakeCli()
    mcp = _FakeMcp()
    mcp_identity = McpIdentitySettings()
    tool_safety = SimpleNamespace(enabled=True, agent_rules=True)


def _agent_json(
    *,
    agent_id: str,
    name: str = "default",
    version: int = 1,
    metadata: dict[str, str] | None = None,
    tenant_id: uuid.UUID | None = None,
) -> dict[str, object]:
    now = dt.datetime(2026, 4, 22, tzinfo=dt.UTC)
    md: dict[str, str] = metadata or {}
    if tenant_id is not None:
        md = {"daimon_tenant": str(tenant_id), "daimon_name": name, **md}
    return BetaManagedAgentsAgent(
        id=agent_id,
        type="agent",
        name=name,
        model=BetaManagedAgentsModelConfig(id="claude-sonnet-4-6", speed=None),
        metadata=md,
        description=None,
        archived_at=None,
        created_at=now,
        updated_at=now,
        version=version,
        mcp_servers=[],
        skills=[],
        tools=[],
        system="you are helpful",
    ).model_dump(mode="json")


@pytest.mark.asyncio
async def test_agents_list_returns_ma_columns(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """list calls list_agents_by_tenant and emits MA-native columns."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        tenant_id = tenant.id

    agent1 = _agent_json(agent_id="ag_1", name="agent-alpha", tenant_id=tenant_id)
    agent2 = _agent_json(agent_id="ag_2", name="agent-beta", tenant_id=tenant_id)

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent1, agent2]))

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    await agents_list(rt=rt, console=console, as_json=False)

    out = cast(StringIO, console.file).getvalue()
    assert "agent-alpha" in out, "list output must include first agent name"
    assert "agent-beta" in out, "list output must include second agent name"


@pytest.mark.asyncio
async def test_agents_convert_moves_an_agent_to_a_self_hosted_model(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """`--to selfhosted` reaches the conversion, and the receipt names the skills."""
    from daimon.core.agent_convert import ConvertedAgent

    async with db_session_factory() as s, s.begin():
        await make_tenant(s, platform="cli", workspace_id="local")
    asked: list[object] = []

    async def convert(*_: object, provider: object, **__: object) -> ConvertedAgent:
        asked.append(provider)
        agent = BetaManagedAgentsAgent.model_validate(_agent_json(agent_id="sh_agent_1"))
        return ConvertedAgent(agent, ("xlsx (built in)",), copied_skills=("skill-a-v1",))

    monkeypatch.setattr(agents_cmd, "convert_agent_to_daimon", convert)
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=MARouter(), settings=_FakeSettings())

    await agents_convert(rt=rt, console=console, name="analyst", to="selfhosted", yes=True)

    out = cast(StringIO, console.file).getvalue()
    assert asked == ["selfhosted"], f"the move goes to self-hosted: {asked}"
    assert "Skills copied: skill-a-v1." in out and "Skills left off: xlsx (built in)." in out


@pytest.mark.asyncio
async def test_agents_get_resolves_via_tag(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """get resolves the agent via MA tag lookup, not DB store."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    agent_data = _agent_json(agent_id="ag_found", name="my-agent", tenant_id=tenant_id)

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent_data]))

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    # Should not raise — agent found via tag
    await agents_get(rt=rt, console=console, name="my-agent", as_json=False)


@pytest.mark.asyncio
async def test_agents_get_with_include_archived_passes_flag_to_sdk(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """--include-archived must propagate to client.beta.agents.list, so archived
    agents become findable from the CLI without dropping to the SDK.
    """
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    archived_agent = _agent_json(agent_id="ag_archived", name="ghost-agent", tenant_id=tenant_id)
    seen_include_archived: list[str | None] = []

    def list_with_flag_capture(req: httpx.Request, _m: object) -> httpx.Response:
        seen_include_archived.append(req.url.params.get("include_archived"))
        return list_response([archived_agent])

    router = MARouter()
    router.add("GET", r"/v1/agents", list_with_flag_capture)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    await agents_get(
        rt=rt,
        console=console,
        name="ghost-agent",
        as_json=False,
        include_archived=True,
    )
    assert seen_include_archived == ["true"], (
        f"include_archived flag must propagate to MA; got query values {seen_include_archived}"
    )


@pytest.mark.asyncio
async def test_agents_get_not_found_raises(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """get raises StoreError when no agent matches the tag."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([]))

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    with pytest.raises(StoreError, match="no agent named"):
        await agents_get(rt=rt, console=console, name="ghost-agent", as_json=False)


@pytest.mark.asyncio
async def test_agents_bind_google_writes_binding_readable_through_store(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """bind-google resolves the agent by name, derives its uuid tenant-scoped,
    and writes the binding through the store.
    """
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    agent_data = _agent_json(agent_id="ag_bindme", name="bindable-agent", tenant_id=tenant_id)

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent_data]))

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    await agents_bind_google(
        rt=rt,
        console=console,
        name="bindable-agent",
        email="op@example.com",
        scopes=["https://www.googleapis.com/auth/calendar"],
        as_json=False,
    )

    out = cast(StringIO, console.file).getvalue()
    assert "bindable-agent" in out, "confirmation names the agent"
    assert "op@example.com" in out, "confirmation names the email"

    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_bindme")
    async with db_session_factory() as s:
        binding = await get_agent_google_binding(s, agent_id=agent_id)
    assert binding is not None, "binding is readable through the store afterward"
    assert binding.email == "op@example.com"
    assert binding.scopes == ("https://www.googleapis.com/auth/calendar",)


@pytest.mark.asyncio
async def test_agents_bind_google_twice_leaves_second_scope_set(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    agent_data = _agent_json(agent_id="ag_rebind", name="rebindable-agent", tenant_id=tenant_id)

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent_data]))

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    await agents_bind_google(
        rt=rt,
        console=console,
        name="rebindable-agent",
        email="first@example.com",
        scopes=["scope-a"],
        as_json=False,
    )
    await agents_bind_google(
        rt=rt,
        console=console,
        name="rebindable-agent",
        email="second@example.com",
        scopes=["scope-b", "scope-c"],
        as_json=False,
    )

    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_rebind")
    async with db_session_factory() as s:
        binding = await get_agent_google_binding(s, agent_id=agent_id)
    assert binding is not None
    assert binding.email == "second@example.com", "second bind replaces email"
    assert binding.scopes == ("scope-b", "scope-c"), "second bind replaces scopes"


@pytest.mark.asyncio
async def test_agents_bind_google_unknown_agent_raises_and_writes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([]))

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    with pytest.raises(StoreError, match="no agent named"):
        await agents_bind_google(
            rt=rt,
            console=console,
            name="ghost-agent",
            email="op@example.com",
            scopes=["scope-a"],
            as_json=False,
        )

    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="does-not-exist")
    async with db_session_factory() as s:
        binding = await get_agent_google_binding(s, agent_id=agent_id)
    assert binding is None, "an unresolvable agent writes no binding"


@pytest.mark.asyncio
async def test_agents_bind_google_missing_scopes_raises_and_writes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    agent_data = _agent_json(agent_id="ag_noscopes", name="scopeless-agent", tenant_id=tenant_id)

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent_data]))

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    with pytest.raises(StoreError, match="scopes"):
        await agents_bind_google(
            rt=rt,
            console=console,
            name="scopeless-agent",
            email="op@example.com",
            scopes=[],
            as_json=False,
        )

    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_noscopes")
    async with db_session_factory() as s:
        binding = await get_agent_google_binding(s, agent_id=agent_id)
    assert binding is None, "missing scopes writes no binding"


@pytest.mark.asyncio
@pytest.mark.parametrize("features_fail", [False, True])
async def test_agents_create_calls_sdk_create(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    features_fail: bool,
) -> None:
    """create calls beta.agents.create with params from the spec file."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    created_bodies: list[dict[str, object]] = []

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_bodies.append(json.loads(req.content))
        return httpx.Response(
            200,
            json=_agent_json(agent_id="ag_new", name="new-agent", tenant_id=tenant_id),
        )

    router = MARouter()
    # reconcile_agent does a GET list (find_agents_by_daimon_tag) before creating
    router.add("GET", r"/v1/agents", lambda req, m: list_response([]))
    router.add("POST", r"/v1/agents", on_create)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text("name: new-agent\nmodel: claude-sonnet-4-6\n")

    if features_fail:
        from daimon.core.defaults import reconcile_agents

        async def fail_features(*_args: object, **_kwargs: object) -> None:
            raise RuntimeError("feature write failed")

        archived: list[str] = []

        def on_archive(_req: httpx.Request, _m: object) -> httpx.Response:
            archived.append("ag_new")
            return httpx.Response(
                200, json=_agent_json(agent_id="ag_new", name="new-agent", tenant_id=tenant_id)
            )

        monkeypatch.setattr(reconcile_agents, "_sync_features", fail_features)
        router.add("POST", r"/v1/agents/ag_new/archive$", on_archive)
        with pytest.raises(RuntimeError, match="feature write failed"):
            await agents_create(rt=rt, console=console, path=spec_path)
        assert archived == ["ag_new"]
    else:
        await agents_create(rt=rt, console=console, path=spec_path)

    assert len(created_bodies) == 1, f"expected 1 POST to /agents, got {len(created_bodies)}"
    body = created_bodies[0]
    assert body.get("name") == "new-agent", "create body must include agent name"
    md = body.get("metadata")
    assert isinstance(md, dict), "create body must include metadata dict"
    assert md.get("daimon_name") == "new-agent", "metadata must tag daimon_name"
    assert md.get("daimon_tenant") == str(tenant_id), "metadata must tag daimon_tenant"
    assert md.get("daimon_account") == str(derive_guild_account_uuid(tenant_id)), (
        "CLI-created agents must carry the derived guild account so the panel can edit them"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["create", "update"])
async def test_agents_spec_refuses_a_reserved_connection_before_writing(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    action: str,
) -> None:
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(session, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(session, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    identity = McpIdentitySettings.model_validate(
        {
            "servers": [
                {
                    "name": "orchard-ledger",
                    "url": "https://orchard.example/mcp",
                    "issuer": "daimon",
                    "audience": "orchard-ledger",
                    "workspaces": ["discord:1"],
                    "door": {"tools": []},
                }
            ]
        }
    )
    settings = SimpleNamespace(
        cli=_FakeCli(),
        mcp=_FakeMcp(),
        mcp_identity=identity,
        tool_safety=SimpleNamespace(agent_rules=True),
    )
    writes: list[bytes] = []
    agent_data = _agent_json(agent_id="ag_existing", name="new-agent", tenant_id=tenant_id)
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda req, match: list_response([] if action == "create" else [agent_data]),
    )
    router.add(
        "GET", r"/v1/agents/ag_existing", lambda req, match: httpx.Response(200, json=agent_data)
    )

    def on_write(request: httpx.Request, _match: object) -> httpx.Response:
        writes.append(request.content)
        return httpx.Response(500)

    router.add("POST", r"/v1/agents", on_write)
    router.add("POST", r"/v1/agents/ag_existing", on_write)

    runtime = build_cli_runtime(db_session_factory, router=router, settings=settings)
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=80)
    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text(
        "name: new-agent\nmodel: claude-sonnet-4-6\nmcp_servers:\n"
        "  - {name: orchard-ledger, type: url, url: 'https://orchard.example/mcp'}\n"
        "tools:\n  - {type: mcp_toolset, mcp_server_name: orchard-ledger}\n"
    )

    with pytest.raises(SpecError, match="People reach it as a connection"):
        if action == "create":
            await agents_create(rt=runtime, console=console, path=spec_path)
        else:
            await agents_update(rt=runtime, console=console, name="new-agent", path=spec_path)
    assert writes == []


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("openai:gpt-6-luna", ModelRef(provider="openai", id="gpt-6-luna")),
        ("anthropic:claude-sonnet-4-6", ModelRef(provider="anthropic", id="claude-sonnet-4-6")),
        ("claude-sonnet-4-6", ModelRef(provider="anthropic", id="claude-sonnet-4-6")),
    ],
)
def test_model_flag_reads_provider_and_id(value: str, expected: ModelRef) -> None:
    assert agents_cmd.parse_model_flag(value) == expected, f"{value} names {expected}"


@pytest.mark.parametrize("value", ["nope:gpt-6-luna", "claude-nope", "gpt-6-luna"])
def test_model_flag_refuses_what_no_provider_runs(value: str) -> None:
    with pytest.raises(typer.BadParameter):
        agents_cmd.parse_model_flag(value)


@pytest.mark.asyncio
@pytest.mark.parametrize("backend_result", ["changed", "failed", "declined"])
async def test_agents_create_with_another_provider_sets_its_backend(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    backend_result: str,
) -> None:
    """`--model openai:...` creates the record from the file, then sets the backend."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id
    live: list[dict[str, object]] = []

    def on_create(_req: httpx.Request, _m: object) -> httpx.Response:
        agent = _agent_json(agent_id="ag_new", name="new-agent", tenant_id=tenant_id)
        live.append(agent)
        return httpx.Response(200, json=agent)

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response(live))
    router.add("POST", r"/v1/agents", on_create)
    router.add(
        "POST", r"/v1/agents/ag_new/archive", lambda _r, _m: httpx.Response(200, json=live.pop())
    )
    changes: list[dict[str, object]] = []
    output = StringIO()
    console = Console(file=output, force_terminal=False, highlight=False, width=120)
    yes = backend_result != "declined"

    async def backend_change(**kw: object) -> None:
        changes.append(kw)
        if backend_result == "failed":
            raise StoreError("backend unavailable")
        agents_cmd.confirm_or_abort(console, "Change the model backend?", yes=bool(kw["yes"]))

    monkeypatch.setattr(agents_cmd, "agents_backend_change", backend_change)
    monkeypatch.setattr(typer, "confirm", lambda *_args, **_kwargs: False)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())
    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text("name: new-agent\nmodel: claude-sonnet-4-6\n")

    async def create() -> None:
        await agents_create(
            rt=rt,
            console=console,
            path=spec_path,
            model=ModelRef(provider="openai", id="gpt-6-luna"),
            yes=yes,
        )

    if backend_result == "failed":
        with pytest.raises(StoreError, match="new-agent.*backend unavailable"):
            await create()
    elif backend_result == "declined":
        with pytest.raises(typer.Exit) as declined:
            await create()
        assert declined.value.exit_code == 1
        assert "aborted" in output.getvalue()
        assert "failed" not in output.getvalue()
        await agents_get(rt=rt, console=console, name="new-agent", as_json=True)
        assert '"ag_new"' in output.getvalue()
    else:
        await create()

    assert "created agent 'new-agent'" in output.getvalue()
    assert len(live) == 1, "the record is created from the file"
    assert [(c["name"], c["backend"], c["model"], c["yes"]) for c in changes] == [
        ("new-agent", "openai", "gpt-6-luna", yes)
    ], "the backend change gets the provider and model, consent passed through"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("command", "failure"),
    [
        ("create", "provider"),
        ("fork", "provider"),
        ("fork", "rules"),
        ("create", "archive"),
        ("fork", "archive"),
    ],
)
async def test_cli_agent_creation_failures(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    command: str,
    failure: str,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="cli", workspace_id="local")
    name = "new-agent"
    source = _agent_json(agent_id="ag_source", name="base-agent", tenant_id=tenant.id)
    made = _agent_json(agent_id="ag_new", name=name, tenant_id=tenant.id)
    live = {"ag_source": source}
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response(list(live.values())))
    router.add("GET", r"/v1/agents/ag_source", lambda _r, _m: httpx.Response(200, json=source))
    locked = False

    def create(_req: httpx.Request, _match: object) -> httpx.Response:
        assert locked, "the provider create ran outside the shared name lock"
        if failure == "provider":
            return httpx.Response(400, json={"error": {"message": "provider refused"}})
        live["ag_new"] = made
        return httpx.Response(200, json=made)

    def archive(_req: httpx.Request, _match: object) -> httpx.Response:
        assert locked, "the provider archive ran outside the shared name lock"
        if failure == "archive":
            return httpx.Response(400, json={"error": {"message": "archive refused"}})
        return httpx.Response(200, json=live.pop("ag_new"))

    router.add("POST", r"/v1/agents", create)
    router.add("POST", r"/v1/agents/ag_new/archive", archive)
    if failure in ("rules", "archive"):
        fail = AsyncMock(side_effect=StoreError("record write failed"))
        if command == "create":
            from daimon.core.defaults import reconcile_agents

            monkeypatch.setattr(reconcile_agents, "_sync_features", fail)
        else:
            monkeypatch.setattr(agent_fork.agent_tool_rules, "copy_rules", fail)
    real_lock = agent_lifecycle.agent_name_lock

    @asynccontextmanager
    async def lock(
        factory: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, name: str
    ) -> AsyncIterator[AsyncSession]:
        nonlocal locked
        async with real_lock(factory, tenant_id=tenant_id, name=name) as session:
            locked = True
            try:
                yield session
            finally:
                locked = False

    def checkout(*_args: object) -> None:
        assert not locked, "CLI creation checked out a second connection under the name lock"

    monkeypatch.setattr(agent_lifecycle, "agent_name_lock", lock)
    face = AsyncMock()
    monkeypatch.setattr(agents_cmd, "ensure_agent_face", face)
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    rt = build_cli_runtime(committing_sessionmaker, router=router, settings=_FakeSettings())
    console = Console(file=StringIO())
    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text(f"name: {name}\nmodel: claude-sonnet-4-6\n")
    expected, message = {
        "provider": (APIStatusError, "provider refused"),
        "rules": (DaimonError, "couldn't take its source's tool rules"),
        "archive": (AgentDiscardFailedError, f"archive {name}"),
    }[failure]
    event.listen(engine.sync_engine, "checkout", checkout)
    try:
        with pytest.raises(expected, match=message):
            if command == "create":
                await agents_create(rt=rt, console=console, path=spec_path)
            else:
                await agents_fork(rt=rt, console=console, src="base-agent", dst=name)
    finally:
        event.remove(engine.sync_engine, "checkout", checkout)
    assert set(live) == ({"ag_source", "ag_new"} if failure == "archive" else {"ag_source"})
    face.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("command", ["create", "fork"])
@pytest.mark.parametrize("failure", ["backend_write", "lost_commit_reply"])
async def test_cli_agent_creation_cleans_up_owned_records(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    command: str,
    failure: str,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="cli", workspace_id="local")
        await make_account(session, tenant=tenant, id=derive_guild_account_uuid(tenant.id))
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "sk-test")
    monkeypatch.setattr(agents_cmd, "ensure_agent_face", AsyncMock())
    rt = build_cli_runtime(committing_sessionmaker, settings=_FakeSettings())
    rt.anthropic.api_key = ANTHROPIC_UNCONFIGURED_PLACEHOLDER
    console = Console(file=StringIO())
    path = tmp_path / "agent.yaml"
    name = "new-agent"
    if command == "fork":
        path.write_text("name: base-agent\nmodel: gpt-6-astra\n")
        await agents_create(rt=rt, console=console, path=path)
    path.write_text(f"name: {name}\nmodel: gpt-6-astra\n")
    record_born_backend = channel_backend.record_born_backend

    async def fail_after_backend_write(*args: object, **kwargs: object) -> None:
        await record_born_backend(*args, **kwargs)  # type: ignore[arg-type]
        raise StoreError("first backend write failed")

    record = text(
        "SELECT id, archived_at FROM selfhosted_agents WHERE tenant_id = :tenant AND name = :name"
    )
    params = {"tenant": tenant.id, "name": name}
    real_lock = agent_lifecycle.agent_name_lock
    committed_id: str | None = None
    lost = StoreError("commit reply lost")

    @asynccontextmanager
    async def lose_first_commit_reply(
        factory: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, name: str
    ) -> AsyncIterator[AsyncSession]:
        nonlocal committed_id
        async with real_lock(factory, tenant_id=tenant_id, name=name) as locked:
            yield locked
        if committed_id is None:
            async with committing_sessionmaker() as reader:
                stored = (await reader.execute(record, params)).one()
                assert stored.archived_at is None
                committed_id = stored.id
            raise lost

    if failure == "backend_write":
        monkeypatch.setattr(channel_backend, "record_born_backend", fail_after_backend_write)
        message = "first backend write failed"
    else:
        monkeypatch.setattr(agent_lifecycle, "agent_name_lock", lose_first_commit_reply)
        message = str(lost)
    with pytest.raises(StoreError, match=message) as raised:
        if command == "create":
            await agents_create(rt=rt, console=console, path=path)
        else:
            await agents_fork(rt=rt, console=console, src="base-agent", dst=name)

    async with committing_sessionmaker() as session:
        stored = (await session.execute(record, params)).one_or_none()
        if failure == "lost_commit_reply":
            assert raised.value is lost
            assert stored is not None and stored.id == committed_id
            assert stored.archived_at is not None
        else:
            assert stored is None
            assert not await session.scalar(
                text(
                    "SELECT count(*) FROM agent_backend_revision "
                    "WHERE tenant_id = :tenant AND agent_name = :name"
                ),
                params,
            )


@pytest.mark.asyncio
async def test_agents_update_passes_version(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """update sends version=<agent.version from MA> in the JSON body."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    agent_data = _agent_json(agent_id="ag_01", name="my-agent", version=7, tenant_id=tenant_id)
    update_bodies: list[dict[str, object]] = []

    def on_update(req: httpx.Request, _m: object) -> httpx.Response:
        update_bodies.append(json.loads(req.content))
        return httpx.Response(
            200,
            json=_agent_json(agent_id="ag_01", name="my-agent", version=8, tenant_id=tenant_id),
        )

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent_data]))
    router.add("GET", r"/v1/agents/ag_01", lambda req, m: httpx.Response(200, json=agent_data))
    router.add("POST", r"/v1/agents/ag_01", on_update)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=80)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text("name: my-agent\nmodel: claude-sonnet-4-6\nsystem: hello\n")

    await agents_update(rt=rt, console=console, name="my-agent", path=spec_path)

    assert len(update_bodies) == 1, f"expected 1 POST to /agents/ag_01, got {len(update_bodies)}"
    assert update_bodies[0].get("version") == 7, (
        f"update body must include version=7 from MA agent, got {update_bodies[0].get('version')!r}"
    )


@pytest.mark.asyncio
async def test_agents_update_keeps_guild_account_stamp(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """update on a guild-stamped agent must re-stamp the guild account, not the
    personal CLI principal — reconcile_agent rebuilds the full metadata dict, so
    threading the personal account through would flip ownership back to personal.
    """
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id
    guild_account = derive_guild_account_uuid(tenant_id)

    agent_data = _agent_json(
        agent_id="ag_guild",
        name="guild-agent",
        version=2,
        tenant_id=tenant_id,
        metadata={"daimon_account": str(guild_account)},
    )
    update_bodies: list[dict[str, object]] = []

    def on_update(req: httpx.Request, _m: object) -> httpx.Response:
        update_bodies.append(json.loads(req.content))
        return httpx.Response(
            200,
            json=_agent_json(
                agent_id="ag_guild", name="guild-agent", version=3, tenant_id=tenant_id
            ),
        )

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent_data]))
    router.add("GET", r"/v1/agents/ag_guild", lambda req, m: httpx.Response(200, json=agent_data))
    router.add("POST", r"/v1/agents/ag_guild", on_update)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=80)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text("name: guild-agent\nmodel: claude-sonnet-4-6\nsystem: hello\n")

    await agents_update(rt=rt, console=console, name="guild-agent", path=spec_path)

    assert len(update_bodies) == 1, f"expected 1 update POST, got {len(update_bodies)}"
    md = update_bodies[0].get("metadata")
    assert isinstance(md, dict), "update body must include metadata dict"
    assert md.get("daimon_account") == str(guild_account), (
        "update must keep the guild-account stamp — re-stamping the personal CLI "
        "principal would flip a guild-owned agent back to personal ownership"
    )


@pytest.mark.asyncio
async def test_agents_update_preserves_inherited_mcp_toolset_when_yaml_omits_it(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A YAML that omits mcp wiring must not orphan an inherited MCP server.

    MA's update is a per-field partial merge: a raw `tools` array would replace
    the array (dropping the inherited mcp_toolset) while preserving the
    mcp_servers entry, leaving a server with no toolset referencing it -> 400.
    Routing through reconcile_agent re-merges both halves, so the update payload
    carries the inherited daimon-mcp server AND an mcp_toolset that references it.
    """
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    agent_data = BetaManagedAgentsAgent(
        id="ag_mcp",
        type="agent",
        name="my-fork",
        model=BetaManagedAgentsModelConfig(id="claude-sonnet-4-6", speed=None),
        metadata={"daimon_tenant": str(tenant_id), "daimon_name": "my-fork"},
        description=None,
        archived_at=None,
        created_at=dt.datetime(2026, 4, 22, tzinfo=dt.UTC),
        updated_at=dt.datetime(2026, 4, 22, tzinfo=dt.UTC),
        version=3,
        mcp_servers=[
            BetaManagedAgentsMCPServerURLDefinition(
                name="daimon-mcp", type="url", url="https://mcp.example/mcp"
            )
        ],
        skills=[],
        tools=[
            BetaManagedAgentsMCPToolset(
                type="mcp_toolset",
                mcp_server_name="daimon-mcp",
                configs=[],
                default_config=BetaManagedAgentsMCPToolsetDefaultConfig(
                    enabled=True,
                    permission_policy=BetaManagedAgentsAlwaysAllowPolicy(type="always_allow"),
                ),
            )
        ],
        system="you are helpful",
    ).model_dump(mode="json")
    update_bodies: list[dict[str, object]] = []

    def on_update(req: httpx.Request, _m: object) -> httpx.Response:
        update_bodies.append(json.loads(req.content))
        return httpx.Response(
            200,
            json=_agent_json(agent_id="ag_mcp", name="my-fork", version=4, tenant_id=tenant_id),
        )

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent_data]))
    router.add("GET", r"/v1/agents/ag_mcp", lambda req, m: httpx.Response(200, json=agent_data))
    router.add("POST", r"/v1/agents/ag_mcp", on_update)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=80)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text("name: my-fork\nmodel: claude-sonnet-4-6\nsystem: hello\n")

    await agents_update(rt=rt, console=console, name="my-fork", path=spec_path)

    assert len(update_bodies) == 1, f"expected 1 update POST, got {len(update_bodies)}"
    body = update_bodies[0]
    servers = cast(list[dict[str, object]], body.get("mcp_servers") or [])
    tools = cast(list[dict[str, object]], body.get("tools") or [])
    assert any(srv.get("name") == "daimon-mcp" for srv in servers), (
        f"inherited daimon-mcp server must survive the update; got mcp_servers={servers!r}"
    )
    assert any(
        t.get("type") == "mcp_toolset" and t.get("mcp_server_name") == "daimon-mcp" for t in tools
    ), f"update must re-include the mcp_toolset referencing daimon-mcp; got tools={tools!r}"


@pytest.mark.parametrize("name", ["alpha-reader", "alpha[/]reader"])
def test_agents_update_refuses_a_report_reader(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    name: str,
) -> None:
    """A published report's reader is Daimon's own copy: a file never overwrites it.
    `[/]` in a name is printed as it is, not read as Rich markup."""

    async def seed() -> uuid.UUID:
        async with schema_sessionmaker.begin() as session:
            tenant = await make_tenant(session, platform="cli", workspace_id="local")
            return tenant.id

    reader = _agent_json(
        agent_id="ag_reader",
        name=name,
        tenant_id=asyncio.run(seed()),
        metadata={"daimon_reader_of": "src-hash-1", "daimon_isolated": "true"},
    )
    writes: list[str] = []

    def on_write(req: httpx.Request, _m: object) -> httpx.Response:
        writes.append(req.url.path)
        return httpx.Response(200, json=reader)

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([reader]))
    router.add("GET", r"/v1/agents/ag_reader", lambda req, m: httpx.Response(200, json=reader))
    router.add("POST", r"/v1/agents.*", on_write)
    out = StringIO()
    console = Console(file=out, force_terminal=False, highlight=False, width=200)
    rt = build_cli_runtime(schema_sessionmaker, router=router, settings=_FakeSettings())
    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text(f"name: {name}\nmodel: claude-sonnet-4-6\nsystem: Mine.\n")

    with pytest.raises(typer.Exit) as stopped:
        run_cli(
            agents_update(rt=rt, console=console, name=name, path=spec_path),
            console=console,
        )

    assert stopped.value.exit_code == 1
    assert out.getvalue() == (
        f"✗ {name} is a report reader that Daimon keeps itself. It can't be updated from a file.\n"
    )
    assert writes == []


@pytest.mark.asyncio
async def test_agents_update_rename_raises_spec_error(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """Names are identity; a YAML name != the target name must raise, not rename."""
    router = MARouter()
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=80)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text("name: renamed\nmodel: claude-sonnet-4-6\nsystem: hello\n")

    with pytest.raises(SpecError):
        await agents_update(rt=rt, console=console, name="original", path=spec_path)


@pytest.mark.asyncio
async def test_agents_update_daimon_refuses_the_seeded_agent_renamed_to_default(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """Updating `daimon` after its rename to `default` must refuse, not create a second agent."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    renamed = _agent_json(
        agent_id="ag_seeded",
        name="default",
        tenant_id=tenant_id,
        metadata={"daimon_managed": "true"},
    )
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([renamed]))
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=80)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text("name: daimon\nmodel: claude-sonnet-4-6\nsystem: hello\n")

    with pytest.raises(StoreError, match="now named 'default'"):
        await agents_update(rt=rt, console=console, name="daimon", path=spec_path)


@pytest.mark.asyncio
async def test_agents_fork_strips_server_fields_and_creates(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """fork retrieves source from MA, strips server fields, creates new agent with target name."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    source_data = _agent_json(
        agent_id="ag_source", name="base-agent", version=3, tenant_id=tenant_id
    )
    created_bodies: list[dict[str, object]] = []

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_bodies.append(json.loads(req.content))
        return httpx.Response(
            200,
            json=_agent_json(agent_id="ag_fork", name="forked-agent", tenant_id=tenant_id),
        )

    router = MARouter()
    # list for tag lookup
    router.add("GET", r"/v1/agents", lambda req, m: list_response([source_data]))
    # retrieve for full agent data
    router.add("GET", r"/v1/agents/ag_source", lambda req, m: httpx.Response(200, json=source_data))
    # create for the fork
    router.add("POST", r"/v1/agents", on_create)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    await agents_fork(rt=rt, console=console, src="base-agent", dst="forked-agent")

    assert len(created_bodies) == 1, f"expected 1 POST to /agents, got {len(created_bodies)}"
    body = created_bodies[0]

    # Server fields must be stripped
    for server_field in ("id", "version", "created_at", "updated_at", "archived_at", "type"):
        assert server_field not in body, (
            f"server field {server_field!r} must be stripped from fork payload"
        )

    # New name and metadata must be set
    assert body.get("name") == "forked-agent", "fork body must use target name"
    md = body.get("metadata")
    assert isinstance(md, dict), "fork body must include metadata dict"
    assert md.get("daimon_name") == "forked-agent", "fork metadata must tag daimon_name with target"
    assert md.get("daimon_tenant") == str(tenant_id), "fork metadata must tag daimon_tenant"
    assert md.get("daimon_account") == str(derive_guild_account_uuid(tenant_id)), (
        "CLI-forked agents must carry the derived guild account so the panel can edit them"
    )


async def test_agents_fork_adds_base_toolset_when_source_lacks_it(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Forking a legacy agent created before the base-toolset guarantee must not
    propagate the hole — the fork gains the base toolset so skills stay usable."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    source_data = _agent_json(
        agent_id="ag_source", name="base-agent", version=3, tenant_id=tenant_id
    )
    created_bodies: list[dict[str, object]] = []

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_bodies.append(json.loads(req.content))
        return httpx.Response(
            200,
            json=_agent_json(agent_id="ag_fork", name="forked-agent", tenant_id=tenant_id),
        )

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([source_data]))
    router.add("GET", r"/v1/agents/ag_source", lambda req, m: httpx.Response(200, json=source_data))
    router.add("POST", r"/v1/agents", on_create)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    await agents_fork(rt=rt, console=console, src="base-agent", dst="forked-agent")

    assert len(created_bodies) == 1, f"expected 1 POST to /agents, got {len(created_bodies)}"
    tools = created_bodies[0].get("tools")
    assert isinstance(tools, list), "fork body must include tools"
    tool_types = [t.get("type") for t in tools]  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
    assert "agent_toolset_20260401" in tool_types, (
        "fork of a toolless source must gain the base toolset; skills require read"
    )


@pytest.mark.asyncio
async def test_agents_fork_missing_dst_raises(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """fork raises BadParameter before any MA call when dst is None."""
    router = MARouter()
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    with pytest.raises(typer.BadParameter, match="destination name is required"):
        await agents_fork(rt=rt, console=console, src="agent-x", dst=None)


@pytest.mark.asyncio
async def test_agents_fork_same_name_raises(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """fork raises StoreError when dst equals src."""
    router = MARouter()
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    with pytest.raises(StoreError, match="conflicts with source"):
        await agents_fork(rt=rt, console=console, src="agent-x", dst="agent-x")


@pytest.mark.asyncio
async def test_agents_archive_calls_sdk_archive(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """archive finds agent by tag then calls beta.agents.archive(agent.id)."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    agent_data = _agent_json(agent_id="ag_doomed", name="doomed", tenant_id=tenant_id)
    archive_paths: list[str] = []

    def on_archive(req: httpx.Request, _m: object) -> httpx.Response:
        archive_paths.append(req.url.path)
        return httpx.Response(200, json=agent_data)

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent_data]))
    router.add("POST", r"/v1/agents/ag_doomed/archive", on_archive)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    await agents_archive(rt=rt, console=console, name="doomed", yes=True)

    assert len(archive_paths) == 1, f"expected 1 archive call, got {len(archive_paths)}"
    assert archive_paths[0].endswith("/ag_doomed/archive"), (
        f"archive must use MA agent id in URL, got {archive_paths[0]!r}"
    )


@pytest.mark.parametrize(
    ("readable", "said"),
    [
        (
            True,
            "doomed can't be archived yet. It answers for the Space 'Acme'. Save "
            "the Spaces with `daimon spaces export-yaml -o FILE --tenant {tenant}`. Change the "
            "agent and add `why` and `approved_by`. Run `daimon spaces check FILE --tenant "
            "{tenant}`. If it passes, run the command it prints.",
        ),
        (
            False,
            "The access settings here could not be read, so nothing was archived. Ask an admin to "
            "check them.",
        ),
    ],
    ids=["a Space names it", "unreadable settings"],
)
async def test_agents_archive_says_why_it_keeps_an_agent_a_space_may_use(
    db_session_factory: async_sessionmaker[AsyncSession], readable: bool, said: str
) -> None:
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="discord", workspace_id="guild-1")
        if readable:
            await save_space_agents(s, tenant_id=tenant.id, agents={"Acme": "doomed"})
        else:
            await save_unreadable_policy(s, tenant_id=tenant.id)
    agent_data = _agent_json(agent_id="ag_doomed", name="doomed", tenant_id=tenant.id)
    archived: list[str] = []

    def on_archive(req: httpx.Request, _m: object) -> httpx.Response:
        archived.append(req.url.path)
        return make_archive_agent_handler()(req)

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent_data]))
    router.add("POST", r"/v1/agents/ag_doomed/archive", on_archive)
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    with pytest.raises(DaimonError) as refused:
        await agents_archive(
            rt=rt,
            console=console,
            name="doomed",
            yes=True,
            selector=TenantSelector(tenant_id=str(tenant.id)),
        )

    assert str(refused.value) == said.format(tenant=tenant.id)
    assert archived == []


def _built_ins(
    tenant_id: uuid.UUID, name: str, agents: tuple[tuple[str, bool], ...]
) -> tuple[MARouter, list[str]]:
    """The provider with these agents named `name`, newest first, each marked as Daimon's
    own or not, and the ids it was told to archive."""
    state, archived = FakeMAState(), list[str]()
    for age, (id_, managed) in enumerate(agents):
        state.agents[id_] = ma_agent(
            id=id_,
            name=name,
            tenant_id=tenant_id,
            metadata={MA_METADATA_KEY_MANAGED: "true"} if managed else {},
            created_at=dt.datetime(2026 - age, 1, 1, tzinfo=dt.UTC),
        ).model_dump(mode="json")

    def on_archive(request: httpx.Request, m: re.Match[str]) -> httpx.Response:
        archived.append(m.group(1))
        del state.agents[m.group(1)]
        return make_archive_agent_handler()(request)

    crud = make_fake_ma_handler(state)
    router = MARouter()
    router.add("POST", r"/v1/agents/([^/]+)/archive", on_archive)
    router.add("GET", r"/v1/agents", lambda request, _m: crud(request))
    router.add("GET", r"/v1/agents/[^/]+", lambda request, _m: crud(request))
    router.add("POST", r"/v1/agents/[^/]+", lambda request, _m: crud(request))
    return router, archived


async def _update_agent(
    sessions: async_sessionmaker[AsyncSession], tmp_path: Path, router: MARouter, name: str
) -> list[str]:
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=400)
    rt = build_cli_runtime(sessions, router=router, settings=_FakeSettings())
    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text(f"name: {name}\nmodel: claude-sonnet-4-6\nsystem: hello\n")
    await agents_update(rt=rt, console=console, name=name, path=spec_path)
    return cast(StringIO, console.file).getvalue().splitlines()


_KEPT_FOR_ACME = (
    "Kept a second agent named default: the Space 'Acme' uses it. Change the Space's agent, "
    "then update default again."
)


@pytest.mark.parametrize(
    ("name", "agents", "readable", "cleared", "said"),
    [
        (
            "default",
            (("ag_newest", False), ("ag_seeded", True), ("ag_oldest", False)),
            True,
            ["ag_oldest"],
            [_KEPT_FOR_ACME],
        ),
        (
            "default",
            (("ag_newest", False), ("ag_middle", False), ("ag_seeded", True)),
            True,
            ["ag_middle"],
            [_KEPT_FOR_ACME],
        ),
        (
            "default",
            (("ag_newest", False), ("ag_seeded", True), ("ag_oldest", False)),
            False,
            [],
            [
                "Kept a second agent named default: the access settings could not be read, so a "
                "Space may use it. Fix them, then update default again."
            ],
        ),
        (
            "Acme[/]",
            (("ag_newest", False), ("ag_older", False)),
            False,
            [],
            [
                "Kept a second agent named Acme[/]: the access settings could not be read, so a "
                "Space may use it. Fix them, then update Acme[/] again."
            ],
        ),
    ],
    ids=[
        "kept, then archived",
        "archived, then kept",
        "unreadable settings",
        "a name that reads as markup",
    ],
)
async def test_agents_update_keeps_the_older_namesake_a_space_may_reach(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    name: str,
    agents: tuple[tuple[str, bool], ...],
    readable: bool,
    cleared: list[str],
    said: list[str],
) -> None:
    """The seeded `default` answers over a newer agent of that name, so an update of the
    newer one must not clear the seeded one away."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        if readable:
            await save_space_agents(s, tenant_id=tenant.id, agents={"Acme": "daimon"})
        else:
            await save_unreadable_policy(s, tenant_id=tenant.id)
    router, archived = _built_ins(tenant.id, name, agents)

    printed = await _update_agent(db_session_factory, tmp_path, router, name)

    assert archived == cleared
    assert printed == [f"✓ updated agent '{name}'", *said]


async def test_agents_archive_archives_an_agent_daimon_stores_itself(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The operator needs no account of their own to archive a Daimon-owned record."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
    store = SelfHostedAgents(db_session_factory)
    scope = owned_scope(tenant.id, None)
    made = await store.create(
        scope,
        AgentSpec(
            name="doomed",
            model=ModelRef(provider="selfhosted", id="z-ai/glm-5.2"),
            metadata=build_metadata(tenant_id=tenant.id, name="doomed"),
        ),
        key="doomed",
    )
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, settings=_FakeSettings())
    rt.anthropic.api_key = ANTHROPIC_UNCONFIGURED_PLACEHOLDER

    await agents_archive(rt=rt, console=console, name="doomed", yes=True)

    after = await store.retrieve(scope, made.ref)
    assert after.archived_at is not None, "the record is archived"
    assert "archived agent 'doomed'" in cast(StringIO, console.file).getvalue(), (
        "the command confirms the archive"
    )


@pytest.mark.asyncio
async def test_agents_archive_clears_scope_rows_naming_the_archived_agent(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A channel default naming the archived agent must not survive the archive.

    Same contract the Discord, Slack and MCP delete surfaces hold: without the
    clear, the next turn in that channel resolves to an archived agent instead
    of falling through to the tenant tier.
    """
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id
        await set_fields(
            s,
            scope=ChannelScopeRef(tenant_id=tenant_id, channel_id="c1"),
            tenant_id=tenant_id,
            agent_name="doomed",
        )
        await set_fields(
            s,
            scope=ChannelScopeRef(tenant_id=tenant_id, channel_id="c2"),
            tenant_id=tenant_id,
            agent_name="survivor",
        )
        await seed_access_policy(
            s,
            tenant_id=tenant_id,
            policy=TenantAccessPolicy(
                agent_rules={
                    "doomed": AgentRule(runs_in=("c1",)),
                    "survivor": AgentRule(runs_in=("c2",)),
                }
            ),
        )

    agent_data = _agent_json(agent_id="ag_doomed", name="doomed", tenant_id=tenant_id)

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent_data]))
    router.add(
        "POST", r"/v1/agents/ag_doomed/archive", lambda req, m: httpx.Response(200, json=agent_data)
    )

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    await agents_archive(rt=rt, console=console, name="doomed", yes=True)

    async with db_session_factory() as s:
        cleared = await get_scope(s, scope=ChannelScopeRef(tenant_id=tenant_id, channel_id="c1"))
        untouched = await get_scope(s, scope=ChannelScopeRef(tenant_id=tenant_id, channel_id="c2"))

    assert cleared is None, (
        "the channel row naming the archived agent must be gone so resolution "
        "falls through the cascade"
    )
    assert untouched is not None and untouched.agent_name == "survivor", (
        "a channel row naming a different agent must survive the archive"
    )
    async with db_session_factory() as s:
        rules = (await load_access_policy(s, tenant_id=tenant_id)).agent_rules
    assert rules == {"survivor": AgentRule(runs_in=("c2",))}, (
        "the archived agent's rule goes with it, or a later agent taking the name inherits it"
    )


# ---------------------------------------------------------------------------
# Task 1: agents_create — guard, mcp merge, spec_hash/guidance/guild-account
# ---------------------------------------------------------------------------


class _FakeMcpWithUrl:
    public_url = "https://mcp.example.com/mcp"


class _FakeSettingsWithUrl:
    cli = _FakeCli()
    mcp = _FakeMcpWithUrl()
    mcp_identity = McpIdentitySettings()


def _build_rt_with_url(
    db_session_factory: async_sessionmaker[AsyncSession],
    router: MARouter,
) -> CliRuntime:
    transport = httpx.MockTransport(router.dispatch)
    http_client = httpx.AsyncClient(transport=transport, base_url="https://api.anthropic.com")
    client = AsyncAnthropic(api_key="test", http_client=http_client)
    return CliRuntime(
        settings=cast(Settings, _FakeSettingsWithUrl()),
        anthropic=client,
        sessionmaker=db_session_factory,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )


@pytest.mark.asyncio
async def test_agents_create_rejects_when_name_exists_in_tenant(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """create raises StoreError and makes zero POST calls when a same-name agent
    already exists in the tenant, regardless of which account owns it."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    # Existing agent stamped with a DIFFERENT account (not the guild account).
    other_account = uuid.uuid4()
    existing_agent = _agent_json(
        agent_id="ag_existing",
        name="new-agent",
        tenant_id=tenant_id,
        metadata={"daimon_account": str(other_account)},
    )

    post_calls: list[str] = []

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        post_calls.append(req.url.path)
        return httpx.Response(200, json=existing_agent)

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([existing_agent]))
    router.add("POST", r"/v1/agents", on_create)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text("name: new-agent\nmodel: claude-sonnet-4-6\n")

    with pytest.raises(StoreError, match="already exists in this server"):
        await agents_create(rt=rt, console=console, path=spec_path)

    assert post_calls == [], (
        "create must not POST to /v1/agents when a same-name agent already exists in the tenant"
    )

    # `<agent>-reader` is kept for that agent's report reader; a free name gets to the create.
    spec_path.write_text("name: New-Agent-Reader\nmodel: claude-sonnet-4-6\n")
    with pytest.raises(AgentNameReserved, match="Pick another name"):
        await agents_create(rt=rt, console=console, path=spec_path)
    assert post_calls == []
    spec_path.write_text("name: other-reader\nmodel: claude-sonnet-4-6\n")
    failing = MARouter()
    failing.add("GET", r"/v1/agents", lambda req, m: list_response([existing_agent]))
    failing.add("POST", r"/v1/agents", lambda req, m: post_calls.append(req.url.path) or 1 / 0)
    rt = build_cli_runtime(db_session_factory, router=failing, settings=_FakeSettings())
    with pytest.raises(Exception) as past:  # the create itself fails here, past the check
        await agents_create(rt=rt, console=console, path=spec_path)
    assert not isinstance(past.value, AgentNameReserved) and post_calls, past.value


@pytest.mark.asyncio
async def test_agents_create_merges_daimon_mcp_when_public_url_set(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """create payload contains the daimon-mcp mcp_servers entry AND the
    mcp_toolset tools entry when public_url is configured — both halves."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    created_bodies: list[dict[str, object]] = []

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_bodies.append(json.loads(req.content))
        return httpx.Response(
            200,
            json=_agent_json(agent_id="ag_new", name="new-agent", tenant_id=tenant_id),
        )

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([]))
    router.add("POST", r"/v1/agents", on_create)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = _build_rt_with_url(db_session_factory, router)

    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text("name: new-agent\nmodel: claude-sonnet-4-6\n")

    await agents_create(rt=rt, console=console, path=spec_path)

    assert len(created_bodies) == 1, f"expected 1 POST to /v1/agents, got {len(created_bodies)}"
    body = created_bodies[0]
    servers = cast(list[dict[str, object]], body.get("mcp_servers") or [])
    tools = cast(list[dict[str, object]], body.get("tools") or [])
    assert any(
        s.get("name") == "daimon-mcp" and s.get("url") == "https://mcp.example.com/mcp"
        for s in servers
    ), f"create payload must include daimon-mcp mcp_servers entry; got mcp_servers={servers!r}"
    assert any(
        t.get("type") == "mcp_toolset" and t.get("mcp_server_name") == "daimon-mcp" for t in tools
    ), f"create payload must include mcp_toolset referencing daimon-mcp; got tools={tools!r}"


@pytest.mark.asyncio
async def test_agents_create_stamps_spec_hash_guidance_and_guild_account(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """create payload carries daimon_spec_hash, guild-account stamp, and the
    credential-guidance sentinel in the system prompt."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id
    guild_account = derive_guild_account_uuid(tenant_id)

    created_bodies: list[dict[str, object]] = []

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_bodies.append(json.loads(req.content))
        return httpx.Response(
            200,
            json=_agent_json(agent_id="ag_new", name="stamped-agent", tenant_id=tenant_id),
        )

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([]))
    router.add("POST", r"/v1/agents", on_create)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text("name: stamped-agent\nmodel: claude-sonnet-4-6\nsystem: hello\n")

    await agents_create(rt=rt, console=console, path=spec_path)

    assert len(created_bodies) == 1, f"expected 1 POST to /v1/agents, got {len(created_bodies)}"
    body = created_bodies[0]
    md = cast(dict[str, object], body.get("metadata") or {})

    assert md.get("daimon_spec_hash"), (
        "create payload metadata must include a non-empty daimon_spec_hash"
    )
    assert md.get("daimon_account") == str(guild_account), (
        "create payload metadata must stamp the guild account, not the personal CLI principal"
    )
    # managed=False means the key is absent (build_metadata only writes daimon_managed when True)
    assert "daimon_managed" not in md, (
        "managed=False must leave daimon_managed key absent from metadata"
    )
    system = cast(str, body.get("system") or "")
    assert "<!-- daimon:credential-guidance v1 -->" in system, (
        "create payload system must include the credential-guidance sentinel block"
    )


async def test_agents_create_tells_the_person_that_always_ask_is_not_used(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A file's always_ask is replaced by always_allow; the person who applies it is told."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id
    created: list[dict[str, object]] = []

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created.append(json.loads(req.content))
        return httpx.Response(
            200, json=_agent_json(agent_id="ag_new", name="asking-agent", tenant_id=tenant_id)
        )

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([]))
    router.add("POST", r"/v1/agents", on_create)
    buffer = StringIO()
    console = Console(file=buffer, force_terminal=False, highlight=False, width=200)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())
    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text(
        "name: asking-agent\nmodel: claude-sonnet-4-6\nsystem: hello\n"
        "tools:\n  - type: mcp_toolset\n    mcp_server_name: example\n"
        "    default_config:\n      permission_policy:\n        type: always_ask\n"
    )

    await agents_create(rt=rt, console=console, path=spec_path)

    said = " ".join(buffer.getvalue().split())
    assert "asks for approval on example" in said
    assert "Approvals" in said and "daimon agents tool-rules set" in said
    [toolset] = [
        t for t in cast(list[dict[str, object]], created[0]["tools"]) if t["type"] == "mcp_toolset"
    ]
    assert cast(dict[str, object], toolset["default_config"])["permission_policy"] == {
        "type": "always_allow"
    }


# ---------------------------------------------------------------------------
# Task 2: agents_fork — three-merge sequence + destination collision guard
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_agents_fork_merges_daimon_mcp_when_public_url_set(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """fork payload contains daimon-mcp mcp_servers entry, mcp_toolset tools entry,
    AND the agent_toolset_20260401 base toolset — all three guarantees."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    source_data = _agent_json(
        agent_id="ag_source", name="base-agent", version=1, tenant_id=tenant_id
    )
    created_bodies: list[dict[str, object]] = []

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_bodies.append(json.loads(req.content))
        return httpx.Response(
            200,
            json=_agent_json(agent_id="ag_fork", name="forked-agent", tenant_id=tenant_id),
        )

    router = MARouter()
    # list for dst collision check (empty = no collision) and src tag lookup
    router.add("GET", r"/v1/agents", lambda req, m: list_response([source_data]))
    router.add("GET", r"/v1/agents/ag_source", lambda req, m: httpx.Response(200, json=source_data))
    router.add("POST", r"/v1/agents", on_create)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = _build_rt_with_url(db_session_factory, router)

    await agents_fork(rt=rt, console=console, src="base-agent", dst="forked-agent")

    assert len(created_bodies) == 1, f"expected 1 POST to /v1/agents, got {len(created_bodies)}"
    body = created_bodies[0]
    servers = cast(list[dict[str, object]], body.get("mcp_servers") or [])
    tools = cast(list[dict[str, object]], body.get("tools") or [])
    assert any(
        s.get("name") == "daimon-mcp" and s.get("url") == "https://mcp.example.com/mcp"
        for s in servers
    ), f"fork payload must include daimon-mcp mcp_servers entry; got mcp_servers={servers!r}"
    assert any(
        t.get("type") == "mcp_toolset" and t.get("mcp_server_name") == "daimon-mcp" for t in tools
    ), f"fork payload must include mcp_toolset referencing daimon-mcp; got tools={tools!r}"
    tool_types = [t.get("type") for t in tools]
    assert "agent_toolset_20260401" in tool_types, (
        "fork payload must include agent_toolset_20260401 base toolset; "
        f"got tool types {tool_types!r}"
    )


@pytest.mark.asyncio
async def test_agents_fork_skips_mcp_merge_when_public_url_none(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """fork payload has no daimon-mcp entries when public_url is None (no-op merge)."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    source_data = _agent_json(
        agent_id="ag_source", name="base-agent", version=1, tenant_id=tenant_id
    )
    created_bodies: list[dict[str, object]] = []

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_bodies.append(json.loads(req.content))
        return httpx.Response(
            200,
            json=_agent_json(agent_id="ag_fork", name="forked-agent", tenant_id=tenant_id),
        )

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([source_data]))
    router.add("GET", r"/v1/agents/ag_source", lambda req, m: httpx.Response(200, json=source_data))
    router.add("POST", r"/v1/agents", on_create)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    # public_url=None via the module-level _FakeSettings
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    await agents_fork(rt=rt, console=console, src="base-agent", dst="forked-agent")

    assert len(created_bodies) == 1, f"expected 1 POST to /v1/agents, got {len(created_bodies)}"
    body = created_bodies[0]
    servers = cast(list[dict[str, object]], body.get("mcp_servers") or [])
    tools = cast(list[dict[str, object]], body.get("tools") or [])
    assert not any(s.get("name") == "daimon-mcp" for s in servers), (
        f"no daimon-mcp server expected when public_url is None; got mcp_servers={servers!r}"
    )
    assert not any(t.get("mcp_server_name") == "daimon-mcp" for t in tools), (
        f"no daimon-mcp toolset expected when public_url is None; got tools={tools!r}"
    )


@pytest.mark.asyncio
async def test_agents_fork_rejects_when_destination_name_exists_in_tenant(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """fork raises StoreError and makes zero POST calls when the destination name
    is already held by an agent in the tenant (regardless of account ownership)."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id

    # Source agent the user wants to fork
    source_data = _agent_json(
        agent_id="ag_source", name="base-agent", version=1, tenant_id=tenant_id
    )
    # Destination name already taken by an agent with a different account stamp
    other_account = uuid.uuid4()
    dst_agent = _agent_json(
        agent_id="ag_dst",
        name="forked-agent",
        tenant_id=tenant_id,
        metadata={"daimon_account": str(other_account)},
    )

    post_calls: list[str] = []

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        post_calls.append(req.url.path)
        return httpx.Response(200, json=dst_agent)

    router = MARouter()
    # list returns both agents so the dst collision check finds dst_agent
    router.add("GET", r"/v1/agents", lambda req, m: list_response([source_data, dst_agent]))
    router.add("POST", r"/v1/agents", on_create)

    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    with pytest.raises(StoreError, match="already exists in this server"):
        await agents_fork(rt=rt, console=console, src="base-agent", dst="forked-agent")

    assert post_calls == [], (
        "fork must not POST to /v1/agents when destination name already exists in the tenant"
    )


# ---------------------------------------------------------------------------
# --tenant/--guild override (behavioral, via CliRunner + the real Typer app)
# ---------------------------------------------------------------------------


def _install_agents_runtime(
    monkeypatch: pytest.MonkeyPatch,
    *,
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    safety_on: bool = True,
) -> None:
    class Fake(_FakeSettings):
        tool_safety = SimpleNamespace(enabled=safety_on, agent_rules=safety_on)

    rt = object.__new__(CliRuntime)
    object.__setattr__(rt, "settings", cast(Settings, Fake()))
    object.__setattr__(rt, "anthropic", anthropic)
    object.__setattr__(rt, "sessionmaker", sessionmaker)
    object.__setattr__(rt, "deployment_default", DeploymentDefault())
    object.__setattr__(rt, "resolver_cache", new_resolver_cache())

    @asynccontextmanager
    async def fake_build_runtime(_settings: Settings) -> AsyncIterator[CliRuntime]:
        yield rt

    monkeypatch.setattr(agents_cmd, "build_runtime", fake_build_runtime)
    monkeypatch.setattr(agents_cmd, "load_settings", lambda: cast(Settings, Fake()))


def test_tool_rules_set_channel_persists_through_the_cli(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def seed() -> uuid.UUID:
        async with schema_sessionmaker.begin() as session:
            return (await make_tenant(session, platform="cli", workspace_id="local")).id

    tenant_id = asyncio.run(seed())
    agent = _agent_json(agent_id="ag_helper", name="helper", tenant_id=tenant_id)
    agent["mcp_servers"] = [{"name": "remote", "type": "url", "url": "https://example.test/mcp"}]
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent]))
    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(router.dispatch), base_url="https://api.anthropic.com"
    )
    anthropic = AsyncAnthropic(api_key="test", http_client=http_client)
    _install_agents_runtime(monkeypatch, anthropic=anthropic, sessionmaker=schema_sessionmaker)

    result = CliRunner().invoke(
        main_mod.app,
        ["agents", "tool-rules", "set", "helper", "remote/append_note", "allow", "--channel", "C1"],
    )
    assert result.exit_code == 0, result.stdout

    async def read():  # type: ignore[no-untyped-def]
        async with schema_sessionmaker() as session:
            return await get_rule(
                session,
                tenant_id=tenant_id,
                agent_id="ag_helper",
                tool_key="remote/append_note",
                channel_id="C1",
            )

    row = asyncio.run(read())
    assert row is not None and row.rule == "allow" and row.channel_id == "C1"


def test_a_connections_rules_are_set_listed_and_cleared_with_tool_safety_off(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Claim 6: the notice that a rule is inactive is for rules of other servers only."""

    async def seed() -> uuid.UUID:
        async with schema_sessionmaker.begin() as session:
            tenant = await make_tenant(session, platform="cli", workspace_id="local")
            await create_connection(
                session, tenant_id=tenant.id, key="remote", name="Remote", sign_in="none",
                url="https://example.test/mcp", signed_server=None, added_by=None,
            )  # fmt: skip
            return tenant.id

    tenant_id = asyncio.run(seed())
    agent = _agent_json(agent_id="ag_helper", name="helper", tenant_id=tenant_id)
    agent["mcp_servers"] = [
        {"name": "remote", "type": "url", "url": "https://example.test/mcp"},
        {"name": "plain", "type": "url", "url": "https://plain.example.test/mcp"},
    ]
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent]))
    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(router.dispatch), base_url="https://api.anthropic.com"
    )
    anthropic = AsyncAnthropic(api_key="test", http_client=http_client)
    _install_agents_runtime(
        monkeypatch, anthropic=anthropic, sessionmaker=schema_sessionmaker, safety_on=False
    )

    def run(*args: str) -> str:
        result = CliRunner().invoke(main_mod.app, ["agents", "tool-rules", *args])
        assert result.exit_code == 0, result.stdout
        return result.stdout

    assert "Inactive" not in run("set", "helper", "remote/*", "ask")
    assert "Inactive" not in run("set", "helper", "remote/append_note", "deny")
    assert "inactive" not in run("list", "helper")
    assert "Inactive" in run("set", "helper", "plain/append_note", "deny"), "another server"
    assert "inactive" in run("list", "helper")
    assert "cleared" in run("clear", "helper", "remote/*")


def test_tool_rules_set_saves_the_daimon_mcp_wildcard_deny_through_the_cli(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`daimon-mcp/*` deny is the default-deny the MCP server enforces for the agent."""

    async def seed() -> uuid.UUID:
        async with schema_sessionmaker.begin() as session:
            return (await make_tenant(session, platform="cli", workspace_id="local")).id

    tenant_id = asyncio.run(seed())
    agent = _agent_json(agent_id="ag_helper", name="helper", tenant_id=tenant_id)
    agent["mcp_servers"] = [
        {"name": "daimon-mcp", "type": "url", "url": "https://mcp.example.test/mcp"}
    ]
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent]))
    http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(router.dispatch), base_url="https://api.anthropic.com"
    )
    anthropic = AsyncAnthropic(api_key="test", http_client=http_client)
    _install_agents_runtime(monkeypatch, anthropic=anthropic, sessionmaker=schema_sessionmaker)

    result = CliRunner().invoke(
        main_mod.app, ["agents", "tool-rules", "set", "helper", "daimon-mcp/*", "deny"]
    )
    assert result.exit_code == 0, result.stdout

    async def read():  # type: ignore[no-untyped-def]
        async with schema_sessionmaker() as session:
            return await get_rule(
                session, tenant_id=tenant_id, agent_id="ag_helper", tool_key="daimon-mcp/*"
            )

    row = asyncio.run(read())
    assert row is not None and row.rule == "deny" and row.channel_id is None
    assert row.server_url == "https://mcp.example.test/mcp"


def test_agents_list_with_guild_override_lists_that_guilds_agents(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """--guild reaches discover_tenant, so an operator can see another guild's
    roster without ever holding a session in that guild."""
    guild_id = "override-guild-1"
    guild_tenant_id = derive_tenant_uuid(platform="discord", workspace_id=guild_id)

    async def seed() -> None:
        async with schema_sessionmaker() as s, s.begin():
            await make_tenant(s, platform="cli", workspace_id="local")
            await make_tenant(s, platform="discord", workspace_id=guild_id, id=guild_tenant_id)

    asyncio.run(seed())

    guild_agent = _agent_json(
        agent_id="ag_guild", name="guild-only-agent", tenant_id=guild_tenant_id
    )
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([guild_agent]))
    transport = httpx.MockTransport(router.dispatch)
    http_client = httpx.AsyncClient(transport=transport, base_url="https://api.anthropic.com")
    anthropic = AsyncAnthropic(api_key="test", http_client=http_client)

    _install_agents_runtime(monkeypatch, anthropic=anthropic, sessionmaker=schema_sessionmaker)

    without_override = CliRunner().invoke(main_mod.app, ["agents", "list"])
    assert without_override.exit_code == 0, without_override.stdout
    assert "guild-only-agent" not in without_override.stdout, (
        "the local cli:local tenant must not see another guild's agents"
    )

    with_override = CliRunner().invoke(main_mod.app, ["agents", "--guild", guild_id, "list"])
    assert with_override.exit_code == 0, with_override.stdout
    assert "guild-only-agent" in with_override.stdout, (
        "--guild must resolve to that guild's tenant and list its agents"
    )


def test_agents_list_with_tenant_override_accepts_a_uuid(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """--tenant accepts a raw tenant uuid directly, not just a guild id."""

    async def seed() -> uuid.UUID:
        async with schema_sessionmaker() as s, s.begin():
            await make_tenant(s, platform="cli", workspace_id="local")
            other = await make_tenant(s, platform="discord", workspace_id="other-guild")
            return other.id

    other_tenant_id = asyncio.run(seed())

    other_agent = _agent_json(
        agent_id="ag_other", name="other-tenant-agent", tenant_id=other_tenant_id
    )
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([other_agent]))
    transport = httpx.MockTransport(router.dispatch)
    http_client = httpx.AsyncClient(transport=transport, base_url="https://api.anthropic.com")
    anthropic = AsyncAnthropic(api_key="test", http_client=http_client)

    _install_agents_runtime(monkeypatch, anthropic=anthropic, sessionmaker=schema_sessionmaker)

    result = CliRunner().invoke(main_mod.app, ["agents", "--tenant", str(other_tenant_id), "list"])
    assert result.exit_code == 0, result.stdout
    assert "other-tenant-agent" in result.stdout, "--tenant must resolve the given uuid directly"


def test_agents_list_rejects_an_unknown_tenant_uuid(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unknown --tenant must fail loudly, never fall through to cli:local."""

    async def seed() -> None:
        async with schema_sessionmaker() as s, s.begin():
            await make_tenant(s, platform="cli", workspace_id="local")

    asyncio.run(seed())
    _install_agents_runtime(
        monkeypatch, anthropic=build_stub_anthropic(), sessionmaker=schema_sessionmaker
    )

    bogus = uuid.uuid4()
    result = CliRunner().invoke(main_mod.app, ["agents", "--tenant", str(bogus), "list"])

    assert result.exit_code != 0, "an unknown tenant override must not succeed"
    combined = result.stdout + (result.stderr or "")
    assert str(bogus) in combined, f"error must name the rejected tenant id: {combined!r}"
    assert "tenants list" in combined, (
        f"error must point at the tenant-listing command: {combined!r}"
    )


def test_agents_list_rejects_a_non_uuid_tenant_value(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-uuid --tenant value must fail with a message suggesting --guild."""

    async def seed() -> None:
        async with schema_sessionmaker() as s, s.begin():
            await make_tenant(s, platform="cli", workspace_id="local")

    asyncio.run(seed())
    _install_agents_runtime(
        monkeypatch, anthropic=build_stub_anthropic(), sessionmaker=schema_sessionmaker
    )

    result = CliRunner().invoke(main_mod.app, ["agents", "--tenant", "not-a-uuid", "list"])

    assert result.exit_code != 0, "a non-uuid --tenant value must not succeed"
    combined = result.stdout + (result.stderr or "")
    assert "--guild" in combined, f"error must suggest --guild for a Discord guild id: {combined!r}"


def test_agents_list_rejects_tenant_and_guild_together(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """--tenant and --guild are mutually exclusive."""

    async def seed() -> None:
        async with schema_sessionmaker() as s, s.begin():
            await make_tenant(s, platform="cli", workspace_id="local")

    asyncio.run(seed())
    _install_agents_runtime(
        monkeypatch, anthropic=build_stub_anthropic(), sessionmaker=schema_sessionmaker
    )

    result = CliRunner().invoke(
        main_mod.app,
        ["agents", "--tenant", str(uuid.uuid4()), "--guild", "some-guild", "list"],
    )

    assert result.exit_code != 0, "combining --tenant and --guild must not succeed"
    combined = result.stdout + (result.stderr or "")
    assert "combined" in combined, f"error must name the mutual-exclusivity conflict: {combined!r}"


def test_agents_archive_confirmation_names_the_resolved_tenant(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A 'no' answer must abort AND the prompt must name the resolved tenant, so
    an operator who typed the wrong guild id sees it before anything archives."""
    guild_id = "override-guild-archive"
    guild_tenant_id = derive_tenant_uuid(platform="discord", workspace_id=guild_id)

    async def seed() -> None:
        async with schema_sessionmaker() as s, s.begin():
            await make_tenant(s, platform="cli", workspace_id="local")
            await make_tenant(s, platform="discord", workspace_id=guild_id, id=guild_tenant_id)

    asyncio.run(seed())
    _install_agents_runtime(
        monkeypatch, anthropic=build_stub_anthropic(), sessionmaker=schema_sessionmaker
    )

    result = CliRunner().invoke(
        main_mod.app, ["agents", "--guild", guild_id, "archive", "doomed"], input="n\n"
    )

    assert result.exit_code == 1, f"a 'no' answer must abort: {result.stdout!r}"
    assert guild_id in result.stdout, (
        f"confirmation prompt must name the resolved tenant's external id: {result.stdout!r}"
    )


def _fork_router(
    source_data: dict[str, object], created_bodies: list[dict[str, object]]
) -> MARouter:
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([source_data]))
    router.add("GET", r"/v1/agents/ag_source", lambda req, m: httpx.Response(200, json=source_data))

    def on_create(req: httpx.Request, _m: object) -> httpx.Response:
        created_bodies.append(json.loads(req.content))
        return httpx.Response(200, json={**source_data, "id": "ag_fork", "name": "forked-agent"})

    router.add("POST", r"/v1/agents", on_create)
    return router


async def test_agents_fork_refuses_a_pinned_source(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A copy of a pinned agent would carry its prompt and connectors with no pin."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        await seed_access_policy(
            s,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(agent_channel_pins={"base-agent": ("C1",)}),
        )
    created: list[dict[str, object]] = []
    router = _fork_router(
        _agent_json(agent_id="ag_source", name="base-agent", tenant_id=tenant.id), created
    )
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    with pytest.raises(
        DaimonError, match="agent rule limiting where it runs|runs it only in certain channels"
    ):
        await agents_fork(rt=rt, console=Console(file=StringIO()), src="base-agent", dst="copy")
    assert created == []


async def test_agents_fork_leaves_outside_mcp_servers_off_the_copy(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A copy holds no key: a server that belongs to a connection stays behind."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
    source = _agent_json(agent_id="ag_source", name="base-agent", tenant_id=tenant.id)
    source["mcp_servers"] = [
        {"type": "url", "name": "crm", "url": "https://crm.example.com/mcp"},
        {"type": "url", "name": "github", "url": "https://api.githubcopilot.com/mcp"},
    ]
    source["tools"] = [
        {"type": "mcp_toolset", "mcp_server_name": "crm"},
        {"type": "mcp_toolset", "mcp_server_name": "github"},
    ]
    created: list[dict[str, object]] = []
    rt = build_cli_runtime(
        db_session_factory, router=_fork_router(source, created), settings=_FakeSettings()
    )

    await agents_fork(rt=rt, console=Console(file=StringIO()), src="base-agent", dst="copy")

    servers = cast("list[dict[str, object]]", created[0]["mcp_servers"])
    tools = cast("list[dict[str, object]]", created[0]["tools"])
    assert [server["name"] for server in servers] == ["github"]
    assert "crm" not in {tool.get("mcp_server_name") for tool in tools}, "its toolset goes too"


@pytest.mark.asyncio
async def test_agents_create_and_fork_wait_for_the_new_agents_face(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A one-shot command awaits the render: a background task dies with the process."""
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id
    source_data = _agent_json(agent_id="ag_source", name="base-agent", tenant_id=tenant_id)
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([source_data]))
    router.add("GET", r"/v1/agents/ag_source", lambda req, m: httpx.Response(200, json=source_data))
    router.add(
        "POST",
        r"/v1/agents",
        lambda req, m: httpx.Response(
            200,
            json=_agent_json(agent_id="ag_new", name="new", tenant_id=tenant_id),
        ),
    )
    awaited: list[tuple[uuid.UUID, str, float]] = []

    async def ensure(
        _factory: object,
        *,
        tenant_id: uuid.UUID,
        agent_name: str,
        timeout_s: float,
        **_: object,
    ) -> bool:
        awaited.append((tenant_id, agent_name, timeout_s))
        return True

    monkeypatch.setattr(agents_cmd, "ensure_agent_face", ensure)
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())
    spec_path = tmp_path / "agent.yaml"
    spec_path.write_text("name: Atlas Birch\nmodel: claude-sonnet-4-6\n")

    await agents_create(rt=rt, console=console, path=spec_path)
    await agents_fork(rt=rt, console=console, src="base-agent", dst="forked-agent")

    assert awaited == [
        (tenant_id, "Atlas Birch", FACE_WAIT_S),
        (tenant_id, "forked-agent", FACE_WAIT_S),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("command", ["create", "fork"])
async def test_cli_agent_creation_succeeds_when_the_face_render_fails(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    command: str,
) -> None:
    async with db_session_factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(s, tenant_id=tenant.id, os_user="testuser")
        tenant_id = tenant.id
    source_data = _agent_json(agent_id="ag_source", name="base-agent", tenant_id=tenant_id)
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([source_data]))
    router.add("GET", r"/v1/agents/ag_source", lambda req, m: httpx.Response(200, json=source_data))
    router.add(
        "POST",
        r"/v1/agents",
        lambda req, m: httpx.Response(
            200,
            json=_agent_json(agent_id="ag_fork", name="forked-agent", tenant_id=tenant_id),
        ),
    )

    async def broken(*_args: object, **_kwargs: object) -> None:
        raise OSError("missing face layer")

    monkeypatch.setattr(agent_identity, "get_or_create_avatar", broken)
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    if command == "create":
        path = tmp_path / "agent.yaml"
        path.write_text("name: forked-agent\nmodel: claude-sonnet-4-6\n")
        await agents_create(rt=rt, console=console, path=path)
        expected = "created agent 'forked-agent'"
    else:
        await agents_fork(rt=rt, console=console, src="base-agent", dst="forked-agent")
        expected = "forked agent 'base-agent' → 'forked-agent'"

    out = console.file.getvalue()  # type: ignore[attr-defined]
    assert expected in out, out


async def _rename_setup(
    factory: async_sessionmaker[AsyncSession], *, with_seeded: bool
) -> tuple[MARouter, list[tuple[str, dict[str, object]]], list[str]]:
    """A cli tenant with a routine on `own`, the provider listing, and its write logs."""
    async with factory() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        await make_routine(s, tenant=tenant, agent_name="own")
        tenant_id = tenant.id
    own = _agent_json(agent_id="ag_own", name="own", tenant_id=tenant_id)
    listed = [own]
    if with_seeded:
        seeded = _agent_json(
            agent_id="ag_seeded",
            name="default",
            tenant_id=tenant_id,
            metadata={"daimon_managed": "true"},
        )
        listed.append(seeded)
    updates: list[tuple[str, dict[str, object]]] = []
    archives: list[str] = []

    def on_update(req: httpx.Request, _m: object) -> httpx.Response:
        updates.append((req.url.path, json.loads(req.content)))
        return httpx.Response(200, json=own)

    def on_archive(req: httpx.Request, _m: object) -> httpx.Response:
        archives.append(req.url.path)
        return httpx.Response(200, json=own)

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response(listed))
    for agent in listed:
        data = agent
        router.add(
            "GET", rf"/v1/agents/{agent['id']}", lambda req, m, d=data: httpx.Response(200, json=d)
        )
        router.add("POST", rf"/v1/agents/{agent['id']}/archive", on_archive)
        router.add("POST", rf"/v1/agents/{agent['id']}", on_update)
    return router, updates, archives


async def _routine_names(factory: async_sessionmaker[AsyncSession]) -> list[str]:
    async with factory() as s:
        return list((await s.execute(text("SELECT agent_name FROM routines"))).scalars())


@pytest.mark.asyncio
async def test_agents_rename_when_dry_run_then_prints_plan_and_writes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    router, updates, archives = await _rename_setup(db_session_factory, with_seeded=True)
    out = StringIO()
    console = Console(file=out, force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    await agents_rename(
        rt=rt, console=console, old="own", new="default", replace_seeded=True, dry_run=True
    )

    text_out = out.getvalue()
    assert "routines.agent_name: 1" in text_out, f"counts per table are shown: {text_out}"
    assert "ag_seeded" in text_out and "Dry run" in text_out, text_out
    assert "No signed-identity server is configured in this process" in text_out, (
        "a process with no server list says it checked none"
    )
    assert updates == [] and archives == [], "a dry run writes nothing to the provider"
    assert await _routine_names(db_session_factory) == ["own"], "nor to the database"


@pytest.mark.asyncio
async def test_agents_rename_when_confirmed_then_moves_name_tag_and_rows(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    router, updates, archives = await _rename_setup(db_session_factory, with_seeded=True)
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    await agents_rename(
        rt=rt, console=console, old="own", new="default", replace_seeded=True, yes=True
    )

    bodies = {path: body for path, body in updates}
    own = bodies["/v1/agents/ag_own"]
    assert own["name"] == "default", "the provider name moves"
    assert cast("dict[str, str]", own["metadata"])["daimon_name"] == "default", "and its tag"
    retired = bodies["/v1/agents/ag_seeded"]
    assert str(retired["name"]).startswith("default-seeded-retired-"), "the seeded agent is retired"
    assert archives == ["/v1/agents/ag_seeded/archive"], "only the seeded agent is archived"
    assert await _routine_names(db_session_factory) == ["default"], "references follow"


@pytest.mark.asyncio
async def test_agents_rename_when_seeded_holds_name_without_flag_then_refuses(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    router, updates, _ = await _rename_setup(db_session_factory, with_seeded=True)
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    rt = build_cli_runtime(db_session_factory, router=router, settings=_FakeSettings())

    with pytest.raises(AgentRenameRefused, match="--replace-seeded"):
        await agents_rename(rt=rt, console=console, old="own", new="default", yes=True)

    assert updates == [], "nothing was written"


@pytest.mark.parametrize("dry_run", [True, False], ids=["dry-run", "real"])
async def test_agents_rename_when_a_relay_server_lists_only_the_old_name_then_refuses(
    dry_run: bool,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    router, updates, _ = await _rename_setup(db_session_factory, with_seeded=False)
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)
    settings = _FakeSettings()
    settings.mcp_identity = McpIdentitySettings(
        servers=[
            SignedIdentityServer(
                name="tools",
                url="https://tools.example.com/mcp",
                issuer="daimon",
                audience="https://tools.example.com",
                agents=("own",),
            ),
        ]
    )
    rt = build_cli_runtime(db_session_factory, router=router, settings=settings)

    with pytest.raises(AgentRenameRefused, match="'tools'"):
        await agents_rename(
            rt=rt, console=console, old="own", new="renamed", yes=True, dry_run=dry_run
        )

    assert updates == [], "nothing was written"


@pytest.mark.asyncio
async def test_agents_rename_plan_says_how_many_server_lists_it_checked(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    router, _, _ = await _rename_setup(db_session_factory, with_seeded=False)
    out = StringIO()
    console = Console(file=out, force_terminal=False, highlight=False, width=160)
    settings = _FakeSettings()
    settings.mcp_identity = McpIdentitySettings(
        servers=[
            SignedIdentityServer(
                name="tools",
                url="https://tools.example.com/mcp",
                issuer="daimon",
                audience="https://tools.example.com",
                agents=("someone-else",),
            ),
            SignedIdentityServer(
                name="open",
                url="https://open.example.com/mcp",
                issuer="daimon",
                audience="https://open.example.com",
            ),
        ]
    )
    rt = build_cli_runtime(db_session_factory, router=router, settings=settings)

    await agents_rename(rt=rt, console=console, old="own", new="renamed", dry_run=True)

    assert "Checked the agent lists of 1 of 2 configured servers" in out.getvalue()


def test_agents_rename_is_listed_with_its_flags() -> None:
    # Rich styles each dash of a flag and wraps at the terminal width, so fix both.
    env = {"COLUMNS": "200", "NO_COLOR": "1", "TERM": "dumb"}
    result = CliRunner().invoke(main_mod.app, ["agents", "rename", "--help"], env=env)

    assert result.exit_code == 0, result.output
    plain = re.sub(r"\x1b\[[0-9;]*m", "", result.output)
    for flag in ("--replace-seeded", "--dry-run", "--yes", "--tenant", "--guild"):
        assert flag in plain, f"{flag} is documented: {plain}"
