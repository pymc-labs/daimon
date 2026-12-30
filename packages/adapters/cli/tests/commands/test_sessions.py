from __future__ import annotations

import json
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from functools import partial
from io import StringIO
from typing import Any

import httpx
import jwt as pyjwt
import pytest
from anthropic import APIError, AsyncAnthropic
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsModelConfig,
    BetaManagedAgentsSession,
    BetaManagedAgentsSessionAgent,
)
from cryptography.fernet import Fernet
from daimon.adapters.cli.commands.sessions import (
    sessions_create,
    sessions_get,
    sessions_memory_counts,
    sessions_start_fresh,
)
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core.agent_mcp_credentials import METADATA_VERSION_KEY
from daimon.core.config import (
    AnthropicSettings,
    CLISettings,
    CryptoSettings,
    DatabaseSettings,
    McpSettings,
    Settings,
)
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME, MA_METADATA_KEY_TENANT
from daimon.core.github_credentials import build_multifernet
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.scope import DeploymentDefault, TenantScopeRef
from daimon.core.stores import workflow_runs
from daimon.core.stores.github_issued_tokens import (
    mark_headless_app_session_closed,
    register_app_session_vault,
)
from daimon.core.stores.identity import get_or_create_cli_principal
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.thread_session_lineage import mark_retired, request_fresh_start
from daimon.core.stores.thread_sessions import create_thread_session, get_thread_session_by_id
from daimon.testing.factories import make_account, make_tenant, make_thread_session
from daimon.testing.ma_models import ma_environment
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.mcp_sign_ins import SignInVaults
from daimon.testing.server_keys import save_agent_mcp_credential
from daimon.testing.workflows import make_world
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    build_fake_anthropic,
    combine_handlers,
    list_response,
    make_fake_ma_handler,
)
from mux.testing.drivers.anthropic.ma_models import EMPTY_SESSION_STATS, EMPTY_SESSION_USAGE
from pydantic import HttpUrl, PostgresDsn, SecretStr
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import build_cli_runtime

_sessions_create = partial(
    sessions_create, agent_flag="agent-sys", environment_flag="env-sys", as_json=False
)


def _fake_settings(mcp: McpSettings | None = None) -> Settings:
    """Validated settings with real defaults; only what the command reads is set."""
    return Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "anthropic": AnthropicSettings(api_key=SecretStr("test")),
            "cli": CLISettings(local_user="testuser"),
            "mcp": mcp or McpSettings(),
        }
    )


def _session_body(
    *,
    session_id: str,
    agent_id: str,
    environment_id: str,
    agent_name: str = "daimon",
    model_id: str = "claude-opus-4-7",
) -> dict[str, Any]:
    """Build a BetaManagedAgentsSession JSON body via SDK Pydantic models."""
    return BetaManagedAgentsSession(
        outcome_evaluations=[],
        id=session_id,
        type="session",
        status="idle",
        agent=BetaManagedAgentsSessionAgent(
            id=agent_id,
            type="agent",
            name=agent_name,
            model=BetaManagedAgentsModelConfig(id=model_id),
            tools=[],
            skills=[],
            mcp_servers=[],
            version=1,
        ),
        environment_id=environment_id,
        metadata={},
        resources=[],
        stats=EMPTY_SESSION_STATS,
        usage=EMPTY_SESSION_USAGE,
        vault_ids=[],
        created_at="2026-04-21T00:00:00Z",  # pyright: ignore[reportArgumentType]
        updated_at="2026-04-21T00:00:00Z",  # pyright: ignore[reportArgumentType]
    ).model_dump(mode="json")


async def _seed_system_defaults(db_session: AsyncSession) -> uuid.UUID:
    """Seed tenant_system_config for the cli:local tenant and return its id.

    The cli:local tenant itself is seeded by the db_session_factory fixture;
    the sessions-create flow resolves its agent/environment against that tenant
    (discover_tenant derives cli:local), so the system defaults must hang off
    the same id.
    """
    tenant_id = derive_tenant_uuid(platform="cli", workspace_id="local")
    await set_fields(
        db_session,
        scope=TenantScopeRef(tenant_id=tenant_id),
        tenant_id=tenant_id,
        agent_name="agent-sys",
        environment_name="env-sys",
    )
    await db_session.commit()
    return tenant_id


def _create_router(
    tenant_id: uuid.UUID,
    session_id: str = "sess_test_01",
    mcp_servers: Sequence[dict[str, str]] = (),
) -> MARouter:
    """Build a MARouter for the sessions-create flow.

    Provides GET /v1/agents and GET /v1/environments (needed by
    resolve_agent_and_environment) and POST /v1/sessions.
    """
    agent_item = BetaManagedAgentsAgent(
        id="agent_sys",
        type="agent",
        name="agent-sys",
        model={"id": "claude-sonnet-4-6"},  # pyright: ignore[reportArgumentType]
        metadata={
            MA_METADATA_KEY_TENANT: str(tenant_id),
            MA_METADATA_KEY_NAME: "agent-sys",
        },
        description=None,
        created_at="2026-04-21T00:00:00Z",  # pyright: ignore[reportArgumentType]
        updated_at="2026-04-21T00:00:00Z",  # pyright: ignore[reportArgumentType]
        version=1,
        mcp_servers=list(mcp_servers),  # pyright: ignore[reportArgumentType]
        skills=[],
        tools=[],
        system=None,
    ).model_dump(mode="json")

    env_item = ma_environment(id="env_sys", name="env-sys", tenant_id=tenant_id).model_dump(
        mode="json"
    )

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, _m: list_response([agent_item]))
    router.add("GET", r"/v1/agents/agent_sys", lambda req, _m: httpx.Response(200, json=agent_item))
    router.add("GET", r"/v1/environments", lambda req, _m: list_response([env_item]))
    router.add(
        "GET", r"/v1/environments/env_sys", lambda req, _m: httpx.Response(200, json=env_item)
    )

    def _sessions_handler(req: httpx.Request, _m: object) -> httpx.Response:
        assert req.method == "POST"
        body = json.loads(req.content)
        return httpx.Response(
            200,
            json=_session_body(
                session_id=session_id,
                agent_id=body["agent"],
                environment_id=body["environment_id"],
            ),
        )

    router.add("POST", r"/v1/sessions", _sessions_handler)
    return router


async def test_sessions_create_json_prints_session_id_agent_env(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    make_stub_anthropic: Any,
    capsys: pytest.CaptureFixture[str],
) -> None:
    tenant_id = await _seed_system_defaults(db_session)
    rt = build_cli_runtime(
        db_session_factory,
        anthropic=make_stub_anthropic(_create_router(tenant_id, "sess_test_01").dispatch),
        settings=_fake_settings(),
    )
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)

    await _sessions_create(rt=rt, console=console, as_json=True)

    out = capsys.readouterr().out.strip()
    payload = json.loads(out)
    assert payload == {
        "session_id": "sess_test_01",
        "agent": "agent-sys",
        "environment": "env-sys",
    }


async def test_sessions_create_bare_prints_session_id(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    make_stub_anthropic: Any,
    capsys: pytest.CaptureFixture[str],
) -> None:
    tenant_id = await _seed_system_defaults(db_session)
    rt = build_cli_runtime(
        db_session_factory,
        anthropic=make_stub_anthropic(_create_router(tenant_id, "sess_bare_42").dispatch),
        settings=_fake_settings(),
    )
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)

    await _sessions_create(rt=rt, console=console)

    out = capsys.readouterr().out.strip()
    assert out == "sess_bare_42"


async def test_sessions_create_mounts_no_memory_store(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    make_stub_anthropic: Any,
) -> None:
    """docs/isolation.md says `daimon sessions create` mounts no memory; this holds it."""
    tenant_id = await _seed_system_defaults(db_session)
    router = _create_router(tenant_id, "sess_nomem")
    seen: list[httpx.Request] = []

    def record(req: httpx.Request) -> httpx.Response:
        seen.append(req)
        return router.dispatch(req)

    rt = build_cli_runtime(
        db_session_factory, anthropic=make_stub_anthropic(record), settings=_fake_settings()
    )
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)

    await _sessions_create(rt=rt, console=console)

    [created] = [r for r in seen if r.method == "POST" and r.url.path == "/v1/sessions"]
    resources = json.loads(created.content).get("resources") or []
    assert [r for r in resources if r.get("type") == "memory_store"] == []
    assert not [r for r in seen if "memory_stores" in r.url.path]


async def test_sessions_create_without_defaults_exits_one_with_apply_hint(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    from daimon.adapters.cli.sessions_bootstrap import SessionBootstrapError

    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_fake_settings())
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)

    with pytest.raises(SessionBootstrapError) as exc_info:
        await _sessions_create(rt=rt, console=console, agent_flag=None, environment_flag=None)
    assert exc_info.value.kind == "defaults_missing"
    assert "daimon defaults apply" in exc_info.value.message


def _retrieve_handler(session_id: str) -> Any:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert session_id in request.url.path
        return httpx.Response(
            200,
            json=_session_body(
                session_id=session_id,
                agent_id="agent_sys",
                environment_id="env_sys",
                agent_name="agent-sys",
                model_id="m",
            ),
        )

    return handler


async def test_sessions_get_json_prints_session_body(
    db_session_factory: async_sessionmaker[AsyncSession],
    make_stub_anthropic: Any,
) -> None:
    rt = build_cli_runtime(
        db_session_factory,
        anthropic=make_stub_anthropic(_retrieve_handler("sess_xyz")),
        settings=_fake_settings(),
    )
    buf = StringIO()
    console = Console(file=buf, force_terminal=False, highlight=False, width=120)

    await sessions_get(rt=rt, console=console, session_id="sess_xyz", as_json=True)

    out = buf.getvalue().strip()
    payload = json.loads(out)
    assert isinstance(payload, list) and len(payload) == 1  # pyright: ignore[reportUnknownArgumentType]
    assert payload[0]["id"] == "sess_xyz"
    assert payload[0]["environment_id"] == "env_sys"


async def test_sessions_get_human_renders_table(
    db_session_factory: async_sessionmaker[AsyncSession],
    make_stub_anthropic: Any,
) -> None:
    rt = build_cli_runtime(
        db_session_factory,
        anthropic=make_stub_anthropic(_retrieve_handler("sess_human")),
        settings=_fake_settings(),
    )
    buf = StringIO()
    console = Console(file=buf, force_terminal=False, highlight=False, width=120)

    await sessions_get(rt=rt, console=console, session_id="sess_human", as_json=False)

    out = buf.getvalue()
    assert "sess_human" in out
    assert "env_sys" in out
    assert "idle" in out


async def test_sessions_memory_counts_lists_unreadable_conversations_by_workspace(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="old-thread",
        account_id=account.id,
        ma_session_id="session_unreadable",
    )
    await db_session.commit()
    state = FakeSessionsState(ma=FakeMAState())
    client = build_fake_anthropic(
        combine_handlers(make_fake_sessions_handler(state), make_fake_ma_handler(state.ma))
    )
    rt = build_cli_runtime(db_session_factory, anthropic=client, settings=_fake_settings())
    output = StringIO()
    console = Console(file=output, force_terminal=False, highlight=False)
    try:
        await sessions_memory_counts(rt=rt, console=console, tenant=tenant.id, as_json=True)
        assert json.loads(output.getvalue()) == [
            {
                "workspace": str(tenant.id),
                "idle": 0,
                "turn_running": 1,
                "turn_paused": 0,
                "waiting_workflow_run": 0,
            }
        ]
    finally:
        await client.close()


async def test_sessions_get_missing_raises_api_error(
    db_session_factory: async_sessionmaker[AsyncSession],
    make_stub_anthropic: Any,
) -> None:
    def not_found(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            404, json={"error": {"type": "not_found_error", "message": "not found"}}
        )

    rt = build_cli_runtime(
        db_session_factory, anthropic=make_stub_anthropic(not_found), settings=_fake_settings()
    )
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)

    with pytest.raises(APIError):
        await sessions_get(rt=rt, console=console, session_id="sess_missing", as_json=True)


def _configured_settings() -> Settings:
    return _fake_settings(
        McpSettings(
            jwt_secret=SecretStr("x" * 32), public_url=HttpUrl("https://mcp.example.com/mcp")
        )
    )


def _create_router_with_vault(
    tenant_id: uuid.UUID,
    captured_credential_bodies: list[dict[str, Any]],
    session_id: str = "sess_cli_vault_01",
) -> MARouter:
    """Build a MARouter for the sessions-create flow with full vault cold path.

    Adds vault routes on top of `_create_router` so `ensure_mcp_vault` runs
    end-to-end: GET /v1/vaults (empty), POST /v1/vaults, POST credentials.
    """
    router = _create_router(tenant_id, session_id)

    router.add(
        "GET",
        r"/v1/vaults",
        lambda req, _m: list_response([]),
    )

    def _vaults_create(req: httpx.Request, _m: object) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "id": "vlt_cli_new",
                "type": "vault",
                "display_name": json.loads(req.content)["display_name"],
                "metadata": None,
                "archived_at": None,
                "created_at": "2026-04-24T00:00:00Z",
            },
        )

    router.add("POST", r"/v1/vaults", _vaults_create)

    def _credentials_create(req: httpx.Request, _m: object) -> httpx.Response:
        captured_credential_bodies.append(json.loads(req.content))
        return httpx.Response(
            200,
            json={
                "id": "vcrd_cli_new",
                "type": "vault_credential",
                "vault_id": "vlt_cli_new",
                "metadata": {},
                "created_at": "2026-04-24T00:00:00Z",
                "updated_at": "2026-04-24T00:00:00Z",
                "auth": {
                    "type": "static_bearer",
                    "mcp_server_url": "https://mcp.example.com/mcp",
                },
            },
        )

    router.add("POST", r"/v1/vaults/vlt_cli_new/credentials", _credentials_create)
    return router


async def test_cli_sessions_create_lands_vault_credential_with_cli_local_scope(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    make_stub_anthropic: Any,
    capsys: pytest.CaptureFixture[str],
) -> None:
    tenant_id = await _seed_system_defaults(db_session)
    captured: list[dict[str, Any]] = []
    router = _create_router_with_vault(tenant_id, captured, "sess_cli_vault_01")

    rt = CliRuntime(
        settings=_configured_settings(),
        anthropic=make_stub_anthropic(router.dispatch),
        sessionmaker=db_session_factory,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)

    await _sessions_create(rt=rt, console=console)

    assert len(captured) == 1, "exactly one credential POST"
    token = captured[0]["auth"]["token"]
    secret = ("x" * 32).encode()
    decoded = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert "platform" not in decoded, "CLI mint no longer emits platform as a wire claim"
    assert "guild_id" not in decoded, "CLI mint no longer emits guild_id as a wire claim"


async def test_cli_sessions_create_back_compat_when_mcp_settings_unset(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    make_stub_anthropic: Any,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """When mcp_settings has no public_url/jwt_secret, no vault calls happen.

    Pinning this from the CLI side: ensure_mcp_vault must NOT be called when
    mcp_settings is unset. The router has no vault routes registered, so any
    vault request would raise.
    """
    tenant_id = await _seed_system_defaults(db_session)
    router = _create_router(tenant_id, "sess_cli_nomcp_01")

    rt = build_cli_runtime(
        db_session_factory,
        anthropic=make_stub_anthropic(router.dispatch),
        settings=_fake_settings(),
    )
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)

    await _sessions_create(rt=rt, console=console)

    out = capsys.readouterr().out.strip()
    assert out == "sess_cli_nomcp_01", "bare-id printed; no vault path taken"


async def test_sessions_create_threads_agent_uuid(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    make_stub_anthropic: Any,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """sessions_create derives agent_uuid from (tenant_id, agent_row.id) and
    threads it into create_session so ensure_agent_mcp_vault uses the per-agent
    vault key daimon-mcp:{account_id}:{agent_uuid}.

    The vault router returns an empty list on GET /v1/vaults, then expects
    POST /v1/vaults with a display_name that encodes the per-agent UUID derived
    from the same (tenant_id, 'agent_sys') pair. If sessions_create omitted
    agent_uuid, create_session would raise ValueError (mcp_settings active +
    agent_uuid=None).
    """
    tenant_id = await _seed_system_defaults(db_session)
    # Pre-compute the expected agent_uuid — same derivation as sessions_create.
    expected_agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="agent_sys")

    vault_display_names_created: list[str] = []

    def vault_create_handler(req: httpx.Request, _m: object) -> httpx.Response:
        body = json.loads(req.content)
        vault_display_names_created.append(body.get("display_name", ""))
        return httpx.Response(
            200,
            json={
                "id": "vlt_agent_uuid_test",
                "type": "vault",
                "display_name": body.get("display_name", ""),
                "metadata": None,
                "archived_at": None,
                "created_at": "2026-04-24T00:00:00Z",
            },
        )

    def cred_create_handler(req: httpx.Request, _m: object) -> httpx.Response:
        body = json.loads(req.content)
        return httpx.Response(
            200,
            json={
                "id": "vcrd_agent_uuid_test",
                "type": "vault_credential",
                "vault_id": "vlt_agent_uuid_test",
                "metadata": {},
                "created_at": "2026-04-24T00:00:00Z",
                "updated_at": "2026-04-24T00:00:00Z",
                "auth": {
                    "type": "static_bearer",
                    "mcp_server_url": body["auth"]["mcp_server_url"],
                },
            },
        )

    router = _create_router(tenant_id, "sess_agent_uuid_01")
    router.add("GET", r"/v1/vaults", lambda req, _m: list_response([]))
    router.add("POST", r"/v1/vaults", vault_create_handler)
    router.add("POST", r"/v1/vaults/vlt_agent_uuid_test/credentials", cred_create_handler)

    rt = CliRuntime(
        settings=_configured_settings(),
        anthropic=make_stub_anthropic(router.dispatch),
        sessionmaker=db_session_factory,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
    )
    console = Console(file=StringIO(), force_terminal=False, highlight=False, width=120)

    await _sessions_create(rt=rt, console=console)

    assert len(vault_display_names_created) == 1, (
        "exactly one vault must be created (cold path — empty vault list)"
    )
    created_name = vault_display_names_created[0]
    assert str(expected_agent_uuid) in created_name, (
        f"vault display_name must encode the per-agent UUID derived from "
        f"(tenant_id, 'agent_sys'); got {created_name!r}"
    )
    assert "agent_sys" not in created_name, (
        "vault display_name must use the derived UUID, not the raw MA agent id"
    )


async def test_sessions_create_copies_stored_tokens_and_clears_the_copy_of_a_removed_one(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The notice after a removal promises this for every session on Claude."""
    tenant_id = await _seed_system_defaults(db_session)
    principal = await get_or_create_cli_principal(
        db_session, tenant_id=tenant_id, os_user="testuser"
    )
    await db_session.commit()
    server = {"type": "url", "name": "docs", "url": "https://docs.example/mcp"}
    kept = {"type": "url", "name": "wiki", "url": "https://wiki.example/mcp"}
    vaults = SignInVaults(_create_router(tenant_id, mcp_servers=[server, kept]))
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="agent_sys")
    copy = vaults.hold(
        principal.account_id,
        agent_id,
        server["url"],
        kind="static_bearer",
        metadata={METADATA_VERSION_KEY: "v1"},
    )
    key = SecretStr(Fernet.generate_key().decode())
    settings = _configured_settings().model_copy(update={"crypto": CryptoSettings(keys=[key])})
    await save_agent_mcp_credential(
        sessionmaker=db_session_factory,
        fernet=build_multifernet([key.get_secret_value()]),
        tenant_id=tenant_id,
        agent_id=agent_id,
        mcp_server_url=kept["url"],
        plaintext_token="shared",
    )
    rt = build_cli_runtime(db_session_factory, anthropic=vaults.client(), settings=settings)

    await _sessions_create(rt=rt, console=Console(file=StringIO()))

    assert capsys.readouterr().out.strip() == "sess_test_01"
    assert copy not in vaults.credentials
    stamped = [c for c in vaults.credentials.values() if METADATA_VERSION_KEY in c["metadata"]]
    assert [c["auth"]["mcp_server_url"] for c in stamped] == [kept["url"]]


async def test_sessions_start_fresh_is_workspace_scoped_and_repeatable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    tenant = await make_tenant(db_session)
    other = await make_tenant(db_session)
    now = datetime.now(UTC)
    row_ids: dict[str, uuid.UUID] = {}
    for name, platform, workspace in (
        ("room", "discord", tenant),
        ("private", "slack", tenant),
        ("web", "web", tenant),
        ("previously-marked", "discord", tenant),
        ("retired", "discord", tenant),
        ("other-workspace", "discord", other),
    ):
        row = await make_thread_session(db_session, tenant=workspace, platform=platform)
        row_ids[name] = row.id
    await mark_retired(db_session, id=row_ids["retired"])
    await request_fresh_start(db_session, id=row_ids["previously-marked"], at=now)
    for name, workspace in (("open", tenant), ("closed", tenant), ("other", other)):
        account = await make_account(db_session, tenant=workspace)
        await register_app_session_vault(
            db_session,
            tenant_id=workspace.id,
            session_id=f"chat-{name}",
            vault_id="vault",
            is_mcp=True,
            is_unmapped=True,
            agent_id=uuid.uuid4(),
            account_id=account.id,
        )
    await mark_headless_app_session_closed(db_session, session_id="chat-closed")
    await db_session.commit()

    lane_runs: dict[str, uuid.UUID] = {}
    nodes = {"a": {"kind": "agent", "instructions": "Review the report"}}
    for workspace in (tenant, other):
        world = await make_world(db_session, nodes, "a", tenant=workspace)
        cases = (
            ("queued", "running", "waiting", "failed", "timed_out", "succeeded")
            if workspace == tenant
            else ("other",)
        )
        for case in cases:
            run = await world.run()
            async with world.sm.begin() as session:
                await workflow_runs.update_run(
                    session, run.id, status="failed" if case == "other" else case
                )
                await workflow_runs.put_lane(
                    session,
                    tenant_id=workspace.id,
                    run_id=run.id,
                    lane="main",
                    agent_id="agent",
                    session_id=f"session-{case}",
                )
                if case == "failed":
                    await workflow_runs.put_lane(
                        session,
                        tenant_id=workspace.id,
                        run_id=run.id,
                        lane="unused",
                        agent_id="agent",
                        session_id=None,
                    )
            lane_runs[case] = run.id
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_fake_settings())

    async def run_command(*, dry_run: bool) -> str:
        out = StringIO()
        await sessions_start_fresh(
            rt=rt,
            console=Console(file=out),
            tenant=tenant.id,
            dry_run=dry_run,
        )
        return out.getvalue()

    async def marked_at(name: str) -> datetime | None:
        row = await get_thread_session_by_id(db_session, id=row_ids[name])
        assert row is not None
        return row.fresh_start_requested_at

    async def lane_session(case: str) -> str | None:
        return await workflow_runs.get_lane(db_session, run_id=lane_runs[case], lane="main")

    preview = await run_command(dry_run=True)
    assert "Live sessions to mark: 3" in preview
    assert "Workflow lanes to archive: 2" in preview
    for name in ("room", "private", "web"):
        assert await marked_at(name) is None
    assert await lane_session("failed") == "session-failed"
    assert await lane_session("timed_out") == "session-timed_out"

    output = await run_command(dry_run=False)
    assert "Live sessions marked: 3" in output
    assert "Open Claude agent chats with GitHub App vaults: 1" in output
    assert "Resumable workflow lanes with sessions: 3" in output
    assert "Workflow lanes archived: 2" in output
    for name in ("room", "private", "web"):
        assert await marked_at(name) is not None
    assert await marked_at("previously-marked") == now
    assert await marked_at("retired") is None
    assert await marked_at("other-workspace") is None
    for case in ("failed", "timed_out"):
        assert await lane_session(case) is None
    for case in ("queued", "running", "waiting", "succeeded", "other"):
        assert await lane_session(case) == f"session-{case}"

    repeated = await run_command(dry_run=False)
    assert "Live sessions marked: 0" in repeated
    assert "Workflow lanes archived: 0" in repeated
    preview = await run_command(dry_run=True)
    assert "Live sessions to mark: 0" in preview
    assert "Workflow lanes to archive: 0" in preview
