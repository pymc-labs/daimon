"""CLI tests for `daimon mcp mint-token`, `daimon mcp url`, and `daimon mcp sweep-credentials`."""

from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import ExitStack
from itertools import product
from pathlib import Path
from typing import Any, cast

import click
import httpx
import jwt as pyjwt
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsVault
from anthropic.types.beta.beta_managed_agents_model_config import BetaManagedAgentsModelConfig
from click.testing import Result
from daimon.adapters.cli import main as main_mod
from daimon.adapters.cli.commands import mcp_registration
from daimon.adapters.cli.commands.mcp import (
    mcp_sweep_credentials,
    mcp_url,
    mint_agent_token,
    mint_token,
)
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core.config import (
    AnthropicSettings,
    CLISettings,
    DatabaseSettings,
    DoorServer,
    McpIdentitySettings,
    McpSettings,
    Settings,
    load_settings,
)
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME, MA_METADATA_KEY_TENANT
from daimon.core.door_registration import (
    eligible_door_registrations,
    erasure_destination,
    erasure_receivers,
    personal_registrations,
    registration_digest,
)
from daimon.core.errors import ConfigError
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.shared_helpers import cred_wire as _cred_wire
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from pydantic import HttpUrl, PostgresDsn, SecretStr
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner


def _build_settings(
    *,
    jwt_secret: str | None = None,
    public_url: str | None = None,
    local_user: str = "testuser",
) -> Settings:
    return Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        cli=CLISettings(local_user=local_user),
        mcp=McpSettings(
            jwt_secret=SecretStr(jwt_secret) if jwt_secret is not None else None,
            public_url=HttpUrl(public_url) if public_url is not None else None,
        ),
    )


@pytest.fixture
def runner() -> CliRunner:
    return CliRunner()


def _make_rt(
    *,
    settings: Settings,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> CliRuntime:
    rt = object.__new__(CliRuntime)
    object.__setattr__(rt, "settings", settings)
    object.__setattr__(rt, "anthropic", cast(AsyncAnthropic, object()))
    object.__setattr__(rt, "sessionmaker", sessionmaker)
    return cast(CliRuntime, rt)


@pytest.mark.asyncio
async def test_mcp_url_prints_public_url() -> None:
    """mcp_url echoes the public URL when configured."""
    settings = _build_settings(public_url="https://mcp.example.com/mcp")
    # Should not raise; output goes to typer.echo (stdout)
    await mcp_url(settings=settings)


@pytest.mark.asyncio
async def test_mcp_url_errors_when_unset() -> None:
    """mcp_url raises ConfigError when DAIMON_MCP__PUBLIC_URL is not set."""
    from daimon.core.errors import ConfigError

    settings = _build_settings(public_url=None)
    with pytest.raises(ConfigError, match="PUBLIC_URL"):
        await mcp_url(settings=settings)


async def _seed_tenant(sm: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    async with sm() as s, s.begin():
        tenant = await make_tenant(s, platform="cli", workspace_id="local")
        return tenant.id


@pytest.mark.asyncio
async def test_mcp_mint_token_prints_verifiable_jwt(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """mint_token writes a verifiable HS256 JWT to stdout."""
    _tenant_id = await _seed_tenant(schema_sessionmaker)

    secret = "a" * 32
    settings = _build_settings(jwt_secret=secret, local_user="alice")
    rt = _make_rt(settings=settings, sessionmaker=schema_sessionmaker)

    await mint_token(rt=rt, os_user="alice")

    out = capsys.readouterr().out
    token = out.strip().splitlines()[-1]

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert "sub" in decoded, "JWT must contain a 'sub' claim"
    uuid.UUID(decoded["sub"])  # raises if not a valid UUID


@pytest.mark.asyncio
async def test_mcp_mint_token_requires_secret(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """mint_token raises ConfigError when DAIMON_MCP__JWT_SECRET is not set."""
    from daimon.core.errors import ConfigError

    settings = _build_settings(jwt_secret=None)
    rt = _make_rt(settings=settings, sessionmaker=schema_sessionmaker)

    with pytest.raises(ConfigError, match="JWT_SECRET"):
        await mint_token(rt=rt, os_user=None)


# ---------------------------------------------------------------------------
# mint-agent-token tests
# ---------------------------------------------------------------------------


def _agent_wire(*, agent_id: str, name: str, tenant_id: uuid.UUID) -> dict[str, Any]:
    """Serialized BetaManagedAgentsAgent for a GET /v1/agents list response."""
    now = dt.datetime(2026, 6, 1, tzinfo=dt.UTC)
    return BetaManagedAgentsAgent(
        id=agent_id,
        type="agent",
        name=name,
        model=BetaManagedAgentsModelConfig(id="claude-sonnet-4-6", speed=None),
        metadata={MA_METADATA_KEY_TENANT: str(tenant_id), MA_METADATA_KEY_NAME: name},
        description=None,
        archived_at=None,
        created_at=now,
        updated_at=now,
        version=1,
        mcp_servers=[],
        skills=[],
        tools=[],
        system="you are helpful",
    ).model_dump(mode="json")


@pytest.mark.asyncio
async def test_mint_agent_token_success_writes_one_row_and_prints_token(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A successful mint prints a token on stdout and writes exactly one
    mcp_tokens row whose label matches what was passed."""
    from daimon.adapters.cli.commands import mcp as mcp_cmd
    from daimon.core.mcp_auth import mint_agent_mcp_token as real_mint_agent_mcp_token
    from daimon.core.stores.mcp_tokens import get_mcp_token

    tenant_id = await _seed_tenant(schema_sessionmaker)

    def handler(req: httpx.Request) -> httpx.Response:
        assert req.method == "GET" and req.url.path == "/v1/agents"
        return httpx.Response(
            200,
            json={
                "data": [_agent_wire(agent_id="ag_reader", name="my-agent", tenant_id=tenant_id)],
                "has_more": False,
            },
        )

    secret = "a" * 32
    settings = _build_settings(jwt_secret=secret)
    anthropic = build_fake_anthropic(handler)
    rt = object.__new__(CliRuntime)
    object.__setattr__(rt, "settings", settings)
    object.__setattr__(rt, "anthropic", anthropic)
    object.__setattr__(rt, "sessionmaker", schema_sessionmaker)
    rt = cast(CliRuntime, rt)

    # Spy on the write call itself — schema-per-test fixtures use
    # schema_translate_map, which raw text() SQL does not honour, so a
    # row-count query would silently hit the wrong schema. Counting real
    # invocations of the store-backed writer is the reliable signal.
    calls: list[dict[str, Any]] = []

    async def spy_mint_agent_mcp_token(session: AsyncSession, **kwargs: Any) -> str:
        calls.append(kwargs)
        return await real_mint_agent_mcp_token(session, **kwargs)

    monkeypatch.setattr(mcp_cmd, "mint_agent_mcp_token", spy_mint_agent_mcp_token)

    await mint_agent_token(
        rt=rt, tenant=str(tenant_id), agent="my-agent", label="ops-debug", ttl_days=90
    )

    out = capsys.readouterr().out
    token = out.strip().splitlines()[-1]
    claims = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert claims["agent_id"], "token must carry an agent_id claim"

    assert len(calls) == 1, "mint_agent_mcp_token (the sole writer) must be called exactly once"
    async with schema_sessionmaker() as s:
        row = await get_mcp_token(s, jti=uuid.UUID(claims["jti"]))
    assert row is not None, "the minted jti must have a corresponding row"
    assert row.label == "ops-debug"


@pytest.mark.asyncio
async def test_mint_agent_token_ttl_days_sets_exp(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """--ttl-days 1 produces a token whose exp claim is about one day out."""
    tenant_id = await _seed_tenant(schema_sessionmaker)

    def handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "data": [_agent_wire(agent_id="ag_ttl", name="ttl-agent", tenant_id=tenant_id)],
                "has_more": False,
            },
        )

    secret = "b" * 32
    settings = _build_settings(jwt_secret=secret)
    anthropic = build_fake_anthropic(handler)
    rt = object.__new__(CliRuntime)
    object.__setattr__(rt, "settings", settings)
    object.__setattr__(rt, "anthropic", anthropic)
    object.__setattr__(rt, "sessionmaker", schema_sessionmaker)
    rt = cast(CliRuntime, rt)

    before = dt.datetime.now(dt.UTC)
    await mint_agent_token(rt=rt, tenant=str(tenant_id), agent="ttl-agent", label=None, ttl_days=1)
    out = capsys.readouterr().out
    token = out.strip().splitlines()[-1]
    claims = pyjwt.decode(token, secret, algorithms=["HS256"])

    expected = before + dt.timedelta(days=1)
    actual = dt.datetime.fromtimestamp(claims["exp"], tz=dt.UTC)
    assert abs((actual - expected).total_seconds()) < 60, (
        "exp should land about one day (ttl_days=1) after mint time"
    )


@pytest.mark.asyncio
async def test_mint_agent_token_unknown_agent_exits_nonzero_and_writes_no_row(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unknown --agent raises ConfigError and writes no token row."""
    from daimon.adapters.cli.commands import mcp as mcp_cmd

    tenant_id = await _seed_tenant(schema_sessionmaker)

    def handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"data": [], "has_more": False})

    settings = _build_settings(jwt_secret="c" * 32)
    anthropic = build_fake_anthropic(handler)
    rt = object.__new__(CliRuntime)
    object.__setattr__(rt, "settings", settings)
    object.__setattr__(rt, "anthropic", anthropic)
    object.__setattr__(rt, "sessionmaker", schema_sessionmaker)
    rt = cast(CliRuntime, rt)

    calls: list[Any] = []

    async def spy_mint_agent_mcp_token(session: AsyncSession, **kwargs: Any) -> str:
        calls.append(kwargs)
        raise AssertionError("must not be called when the agent is unknown")

    monkeypatch.setattr(mcp_cmd, "mint_agent_mcp_token", spy_mint_agent_mcp_token)

    with pytest.raises(ConfigError, match="no-such-agent"):
        await mint_agent_token(
            rt=rt, tenant=str(tenant_id), agent="no-such-agent", label=None, ttl_days=90
        )

    assert calls == [], "the writer must never be reached for an unknown agent"


@pytest.mark.asyncio
async def test_mint_agent_token_requires_secret_writes_no_row(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A settings object with no mcp.jwt_secret exits non-zero and writes no row."""
    from daimon.adapters.cli.commands import mcp as mcp_cmd

    tenant_id = await _seed_tenant(schema_sessionmaker)
    settings = _build_settings(jwt_secret=None)
    rt = _make_rt(settings=settings, sessionmaker=schema_sessionmaker)

    calls: list[Any] = []

    async def spy_mint_agent_mcp_token(session: AsyncSession, **kwargs: Any) -> str:
        calls.append(kwargs)
        raise AssertionError("must not be called when jwt_secret is unset")

    monkeypatch.setattr(mcp_cmd, "mint_agent_mcp_token", spy_mint_agent_mcp_token)

    with pytest.raises(ConfigError, match="JWT_SECRET"):
        await mint_agent_token(
            rt=rt, tenant=str(tenant_id), agent="whatever", label=None, ttl_days=90
        )

    assert calls == [], "the writer must never be reached when jwt_secret is unset"


async def test_an_operator_cannot_label_a_token_as_a_templates_turn(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    rt = _make_rt(settings=_build_settings(jwt_secret="c" * 32), sessionmaker=schema_sessionmaker)
    with pytest.raises(ConfigError, match="Choose another"):
        await mint_agent_token(
            rt=rt, tenant=str(uuid.uuid4()), agent="any", label="openai-agent-turn", ttl_days=90
        )


def test_mcp_mint_agent_token_via_runner_prints_token(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Typer-level smoke: `daimon mcp mint-agent-token` reaches mint_agent_token
    and prints a bare token on stdout."""
    import asyncio
    import contextlib

    from daimon.adapters.cli.commands import mcp as mcp_cmd

    tenant_id = asyncio.run(_seed_tenant(schema_sessionmaker))

    def handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "data": [
                    _agent_wire(agent_id="ag_runner", name="runner-agent", tenant_id=tenant_id)
                ],
                "has_more": False,
            },
        )

    settings = _build_settings(jwt_secret="d" * 32)
    monkeypatch.setattr(mcp_cmd, "load_settings", lambda: settings)

    @contextlib.asynccontextmanager
    async def _fake_build_runtime(_settings: Settings) -> AsyncIterator[CliRuntime]:
        rt = object.__new__(CliRuntime)
        object.__setattr__(rt, "settings", settings)
        object.__setattr__(rt, "anthropic", build_fake_anthropic(handler))
        object.__setattr__(rt, "sessionmaker", schema_sessionmaker)
        yield cast(CliRuntime, rt)

    monkeypatch.setattr(mcp_cmd, "build_runtime", _fake_build_runtime)

    result = runner.invoke(
        main_mod.app,
        ["mcp", "mint-agent-token", "--tenant", str(tenant_id), "--agent", "runner-agent"],
    )
    assert result.exit_code == 0, result.stdout + (result.stderr or "")
    token = result.stdout.strip().splitlines()[-1]
    pyjwt.decode(token, "d" * 32, algorithms=["HS256"])


def test_mcp_url_via_runner_prints_url(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Typer-level smoke: `daimon mcp url` reaches mcp_url and echoes the URL."""
    from daimon.adapters.cli.commands import mcp as mcp_cmd

    monkeypatch.setattr(
        mcp_cmd, "load_settings", lambda: _build_settings(public_url="https://mcp.example.com/mcp")
    )
    result = runner.invoke(main_mod.app, ["mcp", "url"])
    assert result.exit_code == 0, result.stdout + (result.stderr or "")
    assert "https://mcp.example.com/mcp" in result.stdout


def test_mcp_url_via_runner_errors_when_unset(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Typer-level smoke: `daimon mcp url` exits non-zero when URL is unset."""
    from daimon.adapters.cli.commands import mcp as mcp_cmd

    monkeypatch.setattr(mcp_cmd, "load_settings", lambda: _build_settings(public_url=None))
    result = runner.invoke(main_mod.app, ["mcp", "url"])
    combined = result.stdout + (result.stderr or "")
    assert result.exit_code != 0
    assert "PUBLIC_URL" in combined


# ---------------------------------------------------------------------------
# sweep-credentials tests
# ---------------------------------------------------------------------------

_PUBLIC_URL = "https://mcp.example.com/mcp"
_COPILOT_URL = "https://api.githubcopilot.com/mcp"
_JWT_SECRET = "s" * 32


def _vault_wire(vault_id: str, display_name: str) -> dict[str, Any]:
    """Serialized BetaManagedAgentsVault for transport handler responses."""
    return BetaManagedAgentsVault(
        id=vault_id,
        type="vault",
        display_name=display_name,
        metadata={},
        archived_at=None,
        created_at=dt.datetime(2026, 6, 1, tzinfo=dt.UTC),
        updated_at=dt.datetime(2026, 6, 1, tzinfo=dt.UTC),
    ).model_dump(mode="json")


def _make_sweep_rt(
    *,
    handler: Callable[[httpx.Request], httpx.Response] | None = None,
    jwt_secret: str | None = _JWT_SECRET,
    public_url: str | None = _PUBLIC_URL,
) -> CliRuntime:
    """Build a CliRuntime stub for sweep-credentials tests.

    Uses build_fake_anthropic with a transport-level handler for vault operations.
    Dry-run does not touch the registry; apply tests inject their owned session factory.
    """
    settings = _build_settings(jwt_secret=jwt_secret, public_url=public_url)
    anthropic = build_fake_anthropic(handler if handler is not None else _noop_handler)
    # Dry-run never opens a DB session. Apply tests replace this factory.
    dummy_sessionmaker = cast(
        "async_sessionmaker[AsyncSession]",
        object(),
    )
    rt = object.__new__(CliRuntime)
    object.__setattr__(rt, "settings", settings)
    object.__setattr__(rt, "anthropic", anthropic)
    object.__setattr__(rt, "sessionmaker", dummy_sessionmaker)
    return cast(CliRuntime, rt)


def _noop_handler(req: httpx.Request) -> httpx.Response:
    return httpx.Response(200, json={"data": [], "has_more": False})


@pytest.mark.asyncio
async def test_sweep_credentials_dry_run_lists_target_without_writes(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """mcp_sweep_credentials in dry_run mode: exit 0, output lists planned target,
    NO delete/create hits the transport (key safety assertion)."""
    account_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{uuid.uuid4()}"

    mutating_calls: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(
                200,
                json={"data": [_vault_wire("vlt_sweep", display)], "has_more": False},
            )
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_sweep/credentials":
            return httpx.Response(
                200,
                json={
                    "data": [
                        _cred_wire(
                            cred_id="vcrd_stale",
                            vault_id="vlt_sweep",
                            mcp_server_url=_PUBLIC_URL,
                        ),
                    ],
                    "has_more": False,
                },
            )
        mutating_calls.append(f"{req.method} {req.url.path}")
        return httpx.Response(200, json={})

    rt = _make_sweep_rt(handler=handler)
    console = Console(highlight=False)
    # dry_run=True is the default; apply=False maps to dry_run=True.
    await mcp_sweep_credentials(rt=rt, console=console, apply=False)

    assert mutating_calls == [], f"dry_run must not issue any DELETE or POST; got: {mutating_calls}"
    out = capsys.readouterr().out
    assert "vlt_sweep" in out or "vcrd_stale" in out, (
        "dry_run output must mention the planned target vault or cred"
    )


@pytest.mark.asyncio
async def test_sweep_credentials_apply_issues_delete_and_create(
    capsys: pytest.CaptureFixture[str],
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """mcp_sweep_credentials with apply=True: DELETE+POST fired for the public_url cred."""
    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    account_id = account.id
    display = f"daimon-mcp:{account_id}:{uuid.uuid4()}"

    deleted_ids: list[str] = []
    created_bodies: list[dict[str, Any]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(
                200,
                json={"data": [_vault_wire("vlt_apply", display)], "has_more": False},
            )
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_apply/credentials":
            return httpx.Response(
                200,
                json={
                    "data": [
                        _cred_wire(
                            cred_id="vcrd_old",
                            vault_id="vlt_apply",
                            mcp_server_url=_PUBLIC_URL,
                        ),
                    ],
                    "has_more": False,
                },
            )
        if req.method == "DELETE" and "/v1/vaults/vlt_apply/credentials/" in req.url.path:
            cred_id = req.url.path.rsplit("/", 1)[-1]
            deleted_ids.append(cred_id)
            return httpx.Response(200, json={"id": cred_id, "deleted": True})
        if req.method == "POST" and req.url.path == "/v1/vaults/vlt_apply/credentials":
            body: dict[str, Any] = json.loads(req.content)
            created_bodies.append(body)
            return httpx.Response(
                200,
                json={
                    "id": "vcrd_new",
                    "type": "vault_credential",
                    "vault_id": "vlt_apply",
                    "metadata": {},
                    "created_at": "2026-06-29T00:00:00Z",
                    "updated_at": "2026-06-29T00:00:00Z",
                    "auth": {"type": "static_bearer", "mcp_server_url": _PUBLIC_URL},
                },
            )
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    rt = _make_sweep_rt(handler=handler)
    object.__setattr__(rt, "sessionmaker", db_session_factory)
    console = Console(highlight=False)
    await mcp_sweep_credentials(rt=rt, console=console, apply=True)

    assert deleted_ids == ["vcrd_old"], "apply must DELETE the stale cred"
    assert len(created_bodies) == 1, "apply must POST one fresh cred"
    token: str = created_bodies[0]["auth"]["token"]
    claims: dict[str, Any] = pyjwt.decode(token, _JWT_SECRET, algorithms=["HS256"])
    assert "is_admin" not in claims, "recreated token must not carry is_admin"
    assert claims["exp"] - claims["iat"] == 3600
    assert claims["chat_agent_id"] == display.split(":")[2]
    assert isinstance(claims["jti"], str)


@pytest.mark.asyncio
async def test_sweep_credentials_raises_config_error_when_public_url_unset() -> None:
    """mcp_sweep_credentials raises ConfigError when settings.mcp.public_url is None."""
    from daimon.core.errors import ConfigError

    rt = _make_sweep_rt(public_url=None)
    console = Console(highlight=False)
    with pytest.raises(ConfigError, match="PUBLIC_URL"):
        await mcp_sweep_credentials(rt=rt, console=console, apply=False)


@pytest.mark.asyncio
async def test_sweep_credentials_raises_config_error_when_jwt_secret_unset() -> None:
    """mcp_sweep_credentials raises ConfigError when settings.mcp.jwt_secret is None."""
    from daimon.core.errors import ConfigError

    rt = _make_sweep_rt(jwt_secret=None)
    console = Console(highlight=False)
    with pytest.raises(ConfigError, match="JWT_SECRET"):
        await mcp_sweep_credentials(rt=rt, console=console, apply=False)


def test_mcp_sweep_credentials_via_runner_dry_run(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Typer-level smoke: `daimon mcp sweep-credentials` exits 0 (dry-run, no --apply)."""
    from daimon.adapters.cli.commands import mcp as mcp_cmd

    account_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{uuid.uuid4()}"
    mutating_calls: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(
                200,
                json={"data": [_vault_wire("vlt_runner", display)], "has_more": False},
            )
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_runner/credentials":
            return httpx.Response(
                200,
                json={
                    "data": [
                        _cred_wire(
                            cred_id="vcrd_stale",
                            vault_id="vlt_runner",
                            mcp_server_url=_PUBLIC_URL,
                        ),
                    ],
                    "has_more": False,
                },
            )
        mutating_calls.append(f"{req.method} {req.url.path}")
        return httpx.Response(200, json={})

    monkeypatch.setattr(
        mcp_cmd,
        "load_settings",
        lambda: _build_settings(jwt_secret=_JWT_SECRET, public_url=_PUBLIC_URL),
    )
    # Patch build_runtime to use our fake anthropic.
    import contextlib

    @contextlib.asynccontextmanager
    async def _fake_build_runtime(settings: Settings, *, role: str) -> AsyncIterator[CliRuntime]:  # type: ignore[override]
        assert role == "migrate"
        rt = _make_sweep_rt(handler=handler)
        yield rt

    monkeypatch.setattr(mcp_cmd, "build_runtime", _fake_build_runtime)

    result = runner.invoke(main_mod.app, ["mcp", "sweep-credentials"])
    assert result.exit_code == 0, result.stdout + (result.stderr or "")
    assert mutating_calls == [], (
        f"dry_run (no --apply) must not issue any writes; got: {mutating_calls}"
    )


def test_identity_keygen_prints_a_key_its_public_half_matches(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.adapters.cli.commands import mcp as mcp_cmd
    from daimon.core.config import McpIdentitySettings

    made = runner.invoke(main_mod.app, ["mcp", "identity-keygen"])
    assert made.exit_code == 0, made.stdout
    secret_line, jwk_line = made.stdout.splitlines()[:2]
    seed = secret_line.removeprefix("DAIMON_MCP_IDENTITY__SIGNING_KEY=")
    settings = _build_settings().model_copy(
        update={"mcp_identity": McpIdentitySettings(signing_key=SecretStr(seed))}
    )
    monkeypatch.setattr(mcp_cmd, "load_settings", lambda: settings)
    shown = runner.invoke(main_mod.app, ["mcp", "identity-public-key"])
    assert shown.exit_code == 0, shown.stdout
    assert shown.stdout.splitlines()[0] == jwk_line, "the stored key's public half matches"
    assert seed not in shown.stdout, "the public key command never prints the private key"


_REVIEWED_TOOLS = (
    ("find_record", "read"),
    ("change_record", "write"),
    ("remove_record", "needs_a_person"),
)
_REVIEWED_WARNINGS = ("remove_record",)
_PUBLIC_MCP = "https://gateway.example/mcp"
_RECEIVER_MCP = "https://records.example/mcp"
_OFFLINE_LIMIT = (
    "The server was not contacted. A live check is still required before installation.\n"
    "This check does not verify service keys, saved connections, agent or Space access, "
    "tool policies, approval or delivery.\n"
    "Signed-read placement requires Discord. The receiver must serve the exact workspace. "
    "No access was enabled.\n"
)
_OTHER_RECEIVERS = "Other receivers may already have unavailable permissions or destinations.\n"
_FILE_ERROR = "Could not read the reviewed tool file. Check the path and its UTF-8 JSON."
_FILE_SHAPE = (
    "Give a reviewed JSON file with tools, cannot_undo and optional cards, from_apps, "
    "titles and step_tools."
)
_TOOLS_ERROR = "Invalid tools. List each tool once with read, write, needs_a_person or file_edit."
_WARNINGS_ERROR = "Invalid cannot_undo. List each irreversible write once."
_STDIN_ERROR = "Give the deployment choices as one JSON object on standard input."
_DEPLOYMENT_SHAPE = (
    "Invalid deployment choices. Check the required fields and remove unsupported fields."
)
_DEPLOYMENT_MEMBERS = "Give one workspace."
_DEPLOYMENT_RECEIVER = (
    "Give a valid receiver name, HTTPS address, issuer and public certificate if needed."
)
_PERMISSION_TYPE = "Use true or false for erasure, personal_claims and private_answers."
_SETTINGS_ERROR = "Could not load deployment settings. Check the configuration. Values are hidden."
_INCOMPLETE = (
    "Could not complete the registration check. Check the configuration. Values are hidden."
)
_NO_REVIEWED_READ = "The reviewed file has no read tools. Check the declaration."
_NAME_IN_USE = "That name is already in use. Choose a new receiver name."
_ORDINARY_SERVER = "That name is an ordinary server. Choose a signed receiver."
_NO_RECEIVER = "No signed receiver has that name. Check the deployment and server name."
_TRUSTED = "Remove this receiver from trusted annotations before continuing."
_PUBLIC_ADDRESS = "Set a public MCP address without credentials, a query or a fragment."
_NO_SIGNED_READS = (
    "This receiver is unavailable for signed reads. Check its read tools and channel scope."
)
_ADDRESS = "The receiver address conflicts with another connection or cannot be proved distinct. Choose a new address."
_PERMISSION = "An enabled receiver permission has no usable destination. Check the registration."
_PRESERVATION = (
    "This entry would disrupt an existing receiver or its permissions. Choose a different address."
)
_LEGACY_NOTICE = "Some old settings were ignored. Review the original server list.\n"
_WARNING_NOTICE = "Some settings produced warnings. Review the deployment configuration.\n"


def _reviewed_document(
    tools: tuple[tuple[str, str], ...] = _REVIEWED_TOOLS,
    warnings: tuple[str, ...] = _REVIEWED_WARNINGS,
) -> dict[str, Any]:
    return {"tools": [list(pair) for pair in tools], "cannot_undo": list(warnings)}


def _configured_receiver(
    choices: dict[str, Any],
    *,
    reviewed: dict[str, Any] | None = None,
    **overrides: Any,
) -> dict[str, Any]:
    door = _reviewed_document() if reviewed is None else reviewed
    return {
        **choices,
        "auth": "signed",
        "audience": choices["name"],
        "channel_scoped": False,
        "door": {**door, **choices.get("door", {})},
        **overrides,
    }


def _ordinary_receiver(**overrides: Any) -> dict[str, Any]:
    return {
        "name": "archive",
        "url": "https://archive.example/mcp",
        "issuer": "example-issuer",
        "audience": "example-audience",
        **overrides,
    }


@pytest.fixture
def registration_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    monkeypatch.chdir(tmp_path)
    for name in tuple(os.environ):
        if name.upper().startswith("DAIMON_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h/d")
    monkeypatch.setenv("DAIMON_MCP__PUBLIC_URL", _PUBLIC_MCP)
    return {
        "name": "records",
        "url": _RECEIVER_MCP,
        "issuer": "example-issuer",
        "workspaces": ["discord:19"],
    }


@pytest.fixture
def reviewed_file(tmp_path: Path) -> Path:
    reviewed = tmp_path / "withheld-reviewed.json"
    reviewed.write_text(
        json.dumps(
            _reviewed_document(), sort_keys=True, ensure_ascii=False, allow_nan=False, indent=2
        )
        + "\n",
        encoding="utf-8",
    )
    return reviewed


def _configure_receivers(monkeypatch: pytest.MonkeyPatch, *servers: dict[str, Any]) -> None:
    monkeypatch.setenv("DAIMON_MCP_IDENTITY__SERVERS", json.dumps(servers))


def _invoke_registration(
    runner: CliRunner,
    command: str,
    reviewed_file: Path,
    choices: dict[str, Any],
    *,
    name: str = "records",
    stdin: str | bytes | None = None,
) -> Result:
    if command == "identity-entry":
        return runner.invoke(
            main_mod.app,
            ["mcp", command, str(reviewed_file)],
            input=json.dumps(choices) if stdin is None else stdin,
        )
    return runner.invoke(main_mod.app, ["mcp", command, name, str(reviewed_file)], input=stdin)


def _assert_registration_refusal(result: Result, code: int, message: str) -> None:
    assert result.exit_code == code, click.unstyle(result.stderr)
    assert click.unstyle(result.stderr) == message + "\n"
    assert result.stdout == "", "a refusal must not print an entry or report"


def _expected_check(declaration: dict[str, Any], count: str = "3 tools") -> str:
    digest = registration_digest(DoorServer.model_validate(declaration))
    return (
        f"Checked {count} against the reviewed file. "
        "All names, kinds, order, warnings, cards, app uses, titles and step tools match.\n"
        f"Registration digest: {digest}\n" + _OTHER_RECEIVERS + _OFFLINE_LIMIT
    )


def _expected_differences(
    *,
    missing: str = "[]",
    extra: str = "[]",
    kinds: str = "[]",
    warnings: str = "[]",
    cards: str = "[]",
    app_uses: str = "[]",
    titles: str = "[]",
    step_tools: str = "[]",
    order: str = "no",
) -> str:
    return (
        "The configured tools differ from the reviewed file.\n"
        f"Missing from settings: {missing}\n"
        f"Only in settings: {extra}\n"
        f"Changed kinds: {kinds}\n"
        f"Changed warnings: {warnings}\n"
        f"Changed cards: {cards}\n"
        f"Changed app uses: {app_uses}\n"
        f"Changed titles: {titles}\n"
        f"Changed step tools: {step_tools}\n"
        f"Tool order changed: {order}\n"
        "Review the differences and run this check again. Nothing was changed.\n" + _OFFLINE_LIMIT
    )


def test_the_app_uses_of_a_reviewed_file_are_printed_and_compared(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    registration_env: dict[str, Any],
    reviewed_file: Path,
) -> None:
    uses = {"change_record": "everyday", "remove_record": "chat_only", "edit_file": "file"}
    tools = (*_REVIEWED_TOOLS, ("edit_file", "file_edit"))
    reviewed = _reviewed_document(tools) | {"from_apps": uses}
    reviewed_file.write_text(json.dumps(reviewed), encoding="utf-8")
    _configure_receivers(monkeypatch, _ordinary_receiver())
    given = json.dumps(registration_env).encode()
    printed = _invoke_registration(
        runner, "identity-entry", reviewed_file, registration_env, stdin=given
    )
    assert printed.exit_code == 0, printed.stderr
    entry = json.loads(printed.stdout)
    assert entry["door"]["from_apps"] == uses
    assert "1 edits a file you allow for 30 minutes." in printed.stderr

    entry["door"]["from_apps"] = uses | {"change_record": "sensitive"}
    _configure_receivers(monkeypatch, entry)
    compared = _invoke_registration(runner, "identity-check-tools", reviewed_file, registration_env)
    assert compared.exit_code == 1
    assert compared.stdout == _expected_differences(app_uses='["change_record"]')

    del reviewed["from_apps"]["change_record"]
    reviewed_file.write_text(json.dumps(reviewed), encoding="utf-8")
    refused = _invoke_registration(
        runner, "identity-entry", reviewed_file, registration_env, stdin=given
    )
    assert refused.exit_code == 2
    assert refused.stderr.startswith("Invalid from_apps.")


def test_identity_entry_prints_one_loadable_receiver(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    registration_env: dict[str, Any],
    reviewed_file: Path,
) -> None:
    ordinary = _ordinary_receiver()
    _configure_receivers(monkeypatch, ordinary)
    original_settings = os.environ["DAIMON_MCP_IDENTITY__SERVERS"]
    original_file = reviewed_file.read_bytes()
    deployment_input = reviewed_file.with_name("deployment-input.json")
    deployment_input.write_text(json.dumps(registration_env), encoding="utf-8")
    original_input = deployment_input.read_bytes()

    result = _invoke_registration(
        runner, "identity-entry", reviewed_file, registration_env, stdin=original_input
    )

    assert result.exit_code == 0, result.stderr
    expected = {
        "name": "records",
        "url": "https://records.example/mcp",
        "issuer": "example-issuer",
        "workspaces": ["discord:19"],
        "auth": "signed",
        "audience": "records",
        "channel_scoped": False,
        "door": {
            "tools": [
                ["find_record", "read"],
                ["change_record", "write"],
                ["remove_record", "needs_a_person"],
            ],
            "cannot_undo": ["remove_record"],
        },
    }
    element = json.loads(result.stdout)
    assert element == expected, "stdout is one exact JSON object with the supplied tool order"
    assert (
        result.stdout == json.dumps(expected, sort_keys=True, ensure_ascii=False, indent=2) + "\n"
    )
    expected_door = DoorServer.model_validate(expected)
    identity = McpIdentitySettings.model_validate({"servers": [ordinary, element]})
    assert identity.doors == (expected_door,)
    assert [server.name for server in identity.ordinary_servers] == ["archive"]
    assert os.environ["DAIMON_MCP_IDENTITY__SERVERS"] == original_settings
    assert deployment_input.read_bytes() == original_input
    assert reviewed_file.read_bytes() == original_file
    assert set(reviewed_file.parent.iterdir()) == {reviewed_file, deployment_input}
    _configure_receivers(monkeypatch, ordinary, element)
    settings = load_settings(_env_file=None)
    assert settings.mcp_identity.doors == (expected_door,)
    assert settings.mcp_identity.ordinary_servers == identity.ordinary_servers
    (eligible,) = eligible_door_registrations(settings)
    digest = registration_digest(expected_door)
    assert eligible.name == "records" and eligible.digest == digest
    assert result.stderr == (
        "Checked 3 tools. 1 only reads. 1 makes changes. 1 always needs a person.\n"
        "1 change cannot be undone.\n"
        "Account deletion: off. Personal reads: off. Private answer comparison: off.\n"
        f"Registration digest: {digest}\n"
        "Nothing was stored. Review this entry before adding it to the server list.\n"
        + _OTHER_RECEIVERS
        + _OFFLINE_LIMIT
    )


def test_reviewed_cards_survive_entry_and_comparison(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    registration_env: dict[str, Any],
    reviewed_file: Path,
) -> None:
    words = {
        "question": "Change this record?",
        "button": "Change",
        "done": "Record changed.",
        "private": False,
        "fields": [["name", "Name"]],
    }
    reviewed = _reviewed_document() | {
        "cards": {"change_record": words},
        "titles": {"change_record": "Change a record"},
    }
    reviewed_file.write_text(json.dumps(reviewed), encoding="utf-8")
    result = _invoke_registration(runner, "identity-entry", reviewed_file, registration_env)
    assert result.exit_code == 0, result.stderr
    entry = json.loads(result.stdout)
    assert entry["door"] == reviewed
    _configure_receivers(monkeypatch, entry)
    check = _invoke_registration(runner, "identity-check-tools", reviewed_file, registration_env)
    assert check.exit_code == 0
    assert check.stdout == _expected_check(entry)
    words["private"] = True
    reviewed_file.write_text(json.dumps(reviewed), encoding="utf-8")
    check = _invoke_registration(runner, "identity-check-tools", reviewed_file, registration_env)
    assert check.exit_code == 1
    assert check.stdout == _expected_differences(cards='["change_record"]')
    words["private"] = False
    reviewed["titles"] = {"change_record": "Edit a record"}
    reviewed_file.write_text(json.dumps(reviewed), encoding="utf-8")
    check = _invoke_registration(runner, "identity-check-tools", reviewed_file, registration_env)
    assert check.exit_code == 1
    assert check.stdout == _expected_differences(titles='["change_record"]')
    reviewed["titles"] = {"change_record": "Change a record"}
    step = {"kind": "read", "description": "Read one.", "input_schema": {"type": "object"}}
    reviewed["step_tools"] = {"read_one": step}
    reviewed_file.write_text(json.dumps(reviewed), encoding="utf-8")
    check = _invoke_registration(runner, "identity-check-tools", reviewed_file, registration_env)
    assert check.exit_code == 1
    assert check.stdout == _expected_differences(step_tools='["read_one"]')
    _configure_receivers(monkeypatch, _ordinary_receiver())
    made = _invoke_registration(runner, "identity-entry", reviewed_file, registration_env)
    made_entry = json.loads(made.stdout)
    assert made_entry["door"]["step_tools"] == {"read_one": step}
    # A schema that takes `true` is another one than a schema that takes `1`.
    for reviewed_value, configured_value, code in ((True, True, 0), (True, 1, 1)):
        for door, value in (
            (reviewed, reviewed_value),
            (made_entry["door"], configured_value),
        ):
            schema = {"type": "object", "properties": {"x": {"const": value}}}
            door["step_tools"] = {"read_one": step | {"input_schema": schema}}
        _configure_receivers(monkeypatch, made_entry)
        reviewed_file.write_text(json.dumps(reviewed), encoding="utf-8")
        check = _invoke_registration(
            runner, "identity-check-tools", reviewed_file, registration_env
        )
        assert check.exit_code == code, check.stdout
    assert check.stdout == _expected_differences(step_tools='["read_one"]')
    _configure_receivers(monkeypatch, _ordinary_receiver())
    reviewed["step_tools"] = {"change_record": step}
    reviewed_file.write_text(json.dumps(reviewed), encoding="utf-8")
    bad = _invoke_registration(runner, "identity-entry", reviewed_file, registration_env)
    assert bad.exit_code == 2
    assert bad.stderr.startswith(
        "Invalid step_tools. Give each tool, none of them in tools, a name of at most 64 letters, "
        "digits, _, . or -, its kind"
    )
    del reviewed["step_tools"]
    reviewed["titles"] = {"change_record": "Change\na record"}
    reviewed_file.write_text(json.dumps(reviewed), encoding="utf-8")
    bad = _invoke_registration(runner, "identity-entry", reviewed_file, registration_env)
    _assert_registration_refusal(
        bad,
        2,
        "Invalid titles. Name a listed tool and give it at most "
        "40 Latin letters, digits and plain punctuation.",
    )
    reviewed["titles"] = {"change_record": "Change a record"}
    words["private"] = "withheld"
    reviewed_file.write_text(json.dumps(reviewed), encoding="utf-8")
    refusal = (
        'The card for "change_record" is refused at "private": Input should be a valid boolean.'
    )
    bad = _invoke_registration(runner, "identity-entry", reviewed_file, registration_env)
    _assert_registration_refusal(bad, 2, refusal)
    words["private"] = False
    reviewed_file.write_text(json.dumps(reviewed), encoding="utf-8")
    entry["door"]["cards"]["change_record"]["private"] = "withheld"
    _configure_receivers(monkeypatch, entry)
    for command in ("identity-entry", "identity-check-tools"):
        bad = _invoke_registration(runner, command, reviewed_file, registration_env)
        _assert_registration_refusal(bad, 2, f"Could not load deployment settings. {refusal}")


@pytest.mark.parametrize(
    ("tools", "warnings", "differences"),
    [
        pytest.param(_REVIEWED_TOOLS, _REVIEWED_WARNINGS, None, id="match"),
        pytest.param(
            (_REVIEWED_TOOLS[0], _REVIEWED_TOOLS[2]),
            _REVIEWED_WARNINGS,
            {"missing": '["change_record"]'},
            id="missing",
        ),
        pytest.param(
            (*_REVIEWED_TOOLS, ("view_record", "read")),
            _REVIEWED_WARNINGS,
            {"extra": '["view_record"]'},
            id="extra",
        ),
        pytest.param(
            (("find_record", "write"), *_REVIEWED_TOOLS[1:], ("view_record", "read")),
            _REVIEWED_WARNINGS,
            {"kinds": '["find_record"]'},
            id="read-to-write",
        ),
        pytest.param(
            (_REVIEWED_TOOLS[0], ("change_record", "needs_a_person"), _REVIEWED_TOOLS[2]),
            _REVIEWED_WARNINGS,
            {"kinds": '["change_record"]'},
            id="write-to-restricted",
        ),
        pytest.param(_REVIEWED_TOOLS, (), {"warnings": '["remove_record"]'}, id="warning-removed"),
        pytest.param(
            _REVIEWED_TOOLS,
            ("remove_record", "change_record"),
            {"warnings": '["change_record"]'},
            id="warning-added",
        ),
        pytest.param(
            (_REVIEWED_TOOLS[1], _REVIEWED_TOOLS[0], _REVIEWED_TOOLS[2]),
            _REVIEWED_WARNINGS,
            {"order": "yes"},
            id="reordered",
        ),
        pytest.param(
            _REVIEWED_TOOLS, ("remove_record", "change_record"), None, id="warning-reordered"
        ),
    ],
)
def test_identity_check_tools_compares_the_named_receiver(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    registration_env: dict[str, Any],
    reviewed_file: Path,
    tools: tuple[tuple[str, str], ...],
    warnings: tuple[str, ...],
    differences: dict[str, str] | None,
) -> None:
    if differences is not None and differences.get("kinds") == '["find_record"]':
        reviewed_file.write_text(
            json.dumps(_reviewed_document((*_REVIEWED_TOOLS, ("view_record", "read")))),
            encoding="utf-8",
        )
    if differences is None and len(warnings) == 2:
        reviewed_file.write_text(
            json.dumps(_reviewed_document(warnings=("change_record", "remove_record"))),
            encoding="utf-8",
        )
    target = _configured_receiver(registration_env, reviewed=_reviewed_document(tools, warnings))
    other = _configured_receiver(
        {**registration_env, "name": "spare", "url": "https://spare.example/mcp"},
        reviewed=_reviewed_document((("lookup", "read"),), ()),
    )
    _configure_receivers(monkeypatch, _ordinary_receiver(), other, target)
    result = _invoke_registration(runner, "identity-check-tools", reviewed_file, registration_env)

    if differences is None:
        assert result.exit_code == 0, result.stderr
        assert result.stdout == _expected_check(target)
    else:
        assert result.exit_code == 1, result.stderr
        assert result.stdout == _expected_differences(**differences)
    assert result.stderr == "", "a complete clean comparison gives no diagnostic"
    assert "advertised" not in result.stdout, "the offline command did not fetch a catalogue"


@pytest.mark.parametrize("command", ["identity-entry", "identity-check-tools"])
@pytest.mark.parametrize("case", ["missing", "extra", "unknown", "help", "dash-file"])
def test_identity_entry_and_check_usage(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    registration_env: dict[str, Any],
    reviewed_file: Path,
    command: str,
    case: str,
) -> None:
    is_entry = command == "identity-entry"
    arguments = [] if is_entry else ["records"]
    if not is_entry:
        _configure_receivers(monkeypatch, _configured_receiver(registration_env))
    if case == "help":
        result = runner.invoke(main_mod.app, ["mcp", command, "--help"], terminal_width=100)
        assert result.exit_code == 0, click.unstyle(result.stderr)
        output = " ".join(click.unstyle(result.stdout).split())
        help_text = (
            "Read deployment choices from standard input and print one signed receiver entry."
            if is_entry
            else "Compare a configured receiver with its reviewed tool file without contacting it."
        )
        assert help_text in output
        assert "The reviewed tool file." in output
        assert ("The configured receiver name." in output) is (not is_entry)
        assert result.stderr == ""
        return
    if case == "dash-file":
        Path("-reviewed.json").write_bytes(reviewed_file.read_bytes())
        result = runner.invoke(
            main_mod.app,
            ["mcp", command, *arguments, "--", "-reviewed.json"],
            input=json.dumps(registration_env) if is_entry else None,
        )
        assert result.exit_code == 0, click.unstyle(result.stderr)
        if is_entry:
            assert json.loads(result.stdout) == _configured_receiver(registration_env)
        else:
            assert result.stdout == _expected_check(_configured_receiver(registration_env))
        return
    if case == "extra":
        arguments += [str(reviewed_file), "withheld-argument"]
    elif case == "unknown":
        arguments += [str(reviewed_file), "--withheld-option=withheld-secret"]
    usage = "FILE" if is_entry else "NAME FILE"
    result = runner.invoke(main_mod.app, ["mcp", command, *arguments])

    _assert_registration_refusal(result, 2, f"Use daimon mcp {command} {usage}")


@pytest.mark.parametrize("command", ["identity-entry", "identity-check-tools"])
@pytest.mark.parametrize(
    ("content", "message"),
    [
        pytest.param(None, _FILE_ERROR, id="missing"),
        pytest.param("directory", _FILE_ERROR, id="unreadable"),
        pytest.param(b"\xff", _FILE_ERROR, id="utf8"),
        pytest.param(b'{"tools":[],"tools":[],"cannot_undo":[]}', _FILE_ERROR, id="repeat-outer"),
        pytest.param(b'{"door":{"tools":[],"tools":[]}}', _FILE_ERROR, id="repeat-nested"),
        pytest.param(b'{"tools":', _FILE_ERROR, id="malformed"),
        pytest.param(b'{"tools":NaN,"cannot_undo":[]}', _FILE_ERROR, id="nonfinite"),
        pytest.param(b'{"tools":[],"cannot_undo":1e400}', _FILE_ERROR, id="overflow"),
        pytest.param(
            b'{"tools":[["\\ud800","read"]],"cannot_undo":[]}', _FILE_ERROR, id="surrogate"
        ),
        pytest.param(b'{"tools":[],"cannot_undo":[]} {}', _FILE_ERROR, id="trailing"),
        pytest.param(
            {"door": {"display_name": "withheld-display", "tools": {"reads": []}}},
            _FILE_SHAPE,
            id="old-report",
        ),
        pytest.param({"door": _reviewed_document()}, _FILE_SHAPE, id="wrapped"),
        pytest.param(
            {
                "name": "withheld-name",
                "url": "https://withheld.example/mcp",
                "door": _reviewed_document(),
            },
            _FILE_SHAPE,
            id="server",
        ),
        pytest.param({"tools": []}, _FILE_SHAPE, id="missing-member"),
        pytest.param(
            {**_reviewed_document(), "digest": "withheld-digest"}, _FILE_SHAPE, id="extra-member"
        ),
        pytest.param([], _FILE_SHAPE, id="non-object"),
        pytest.param(
            {"tools": [["find_record"]], "cannot_undo": []}, _TOOLS_ERROR, id="pair-length"
        ),
        pytest.param({"tools": ["find_record"], "cannot_undo": []}, _TOOLS_ERROR, id="pair-scalar"),
        pytest.param(
            {"tools": {"find_record": "read"}, "cannot_undo": []}, _TOOLS_ERROR, id="table-object"
        ),
        pytest.param({"tools": [[1, "read"]], "cannot_undo": []}, _TOOLS_ERROR, id="name-scalar"),
        pytest.param(
            _reviewed_document((_REVIEWED_TOOLS[0], _REVIEWED_TOOLS[0]), ()),
            _TOOLS_ERROR,
            id="duplicate-tool",
        ),
        pytest.param(
            _reviewed_document((("invalid\nname", "read"),), ()), _TOOLS_ERROR, id="control"
        ),
        pytest.param(
            _reviewed_document((("find_record", "withheld-kind"),), ()), _TOOLS_ERROR, id="kind"
        ),
        pytest.param(
            {"tools": [], "cannot_undo": "withheld-warning"}, _WARNINGS_ERROR, id="warnings-scalar"
        ),
        pytest.param(
            _reviewed_document(warnings=("remove_record", "remove_record")),
            _WARNINGS_ERROR,
            id="repeated-warning",
        ),
        pytest.param(
            _reviewed_document(warnings=("find_record",)), _WARNINGS_ERROR, id="read-warning"
        ),
        pytest.param(
            _reviewed_document(warnings=("withheld-warning",)),
            _WARNINGS_ERROR,
            id="unknown-warning",
        ),
        pytest.param(_reviewed_document((), ()), _NO_REVIEWED_READ, id="empty"),
        pytest.param(
            _reviewed_document(_REVIEWED_TOOLS[1:], _REVIEWED_WARNINGS),
            _NO_REVIEWED_READ,
            id="write-only",
        ),
        pytest.param(_reviewed_document(_REVIEWED_TOOLS[:1], ()), None, id="read-only"),
    ],
)
def test_identity_entry_reviewed_input(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    registration_env: dict[str, Any],
    reviewed_file: Path,
    command: str,
    content: object,
    message: str | None,
) -> None:
    if content is None:
        reviewed_file.unlink()
    elif content == "directory":
        reviewed_file = reviewed_file.parent
    else:
        reviewed_file.write_bytes(
            content if isinstance(content, bytes) else json.dumps(content).encode()
        )
    if command == "identity-check-tools" and message is None:
        _configure_receivers(
            monkeypatch,
            _configured_receiver(
                registration_env, reviewed=_reviewed_document(_REVIEWED_TOOLS[:1], ())
            ),
        )
    if message is not None:
        monkeypatch.delenv("DAIMON_DATABASE__URL")
    stdin = "withheld-malformed-input" if message not in (None, _NO_REVIEWED_READ) else None
    result = _invoke_registration(runner, command, reviewed_file, registration_env, stdin=stdin)

    if message is not None:
        _assert_registration_refusal(result, 1 if message == _NO_REVIEWED_READ else 2, message)
    else:
        assert result.exit_code == 0, result.stderr
        if command == "identity-entry":
            assert json.loads(result.stdout)["door"] == {
                "tools": [["find_record", "read"]],
                "cannot_undo": [],
            }
        else:
            assert "Checked 1 tool against the reviewed file." in result.stdout


@pytest.fixture(scope="module")
def public_certificate() -> str:
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "records.example")])
    start = dt.datetime(2025, 1, 1, tzinfo=dt.UTC)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(start)
        .not_valid_after(start + dt.timedelta(days=3650))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    return certificate.public_bytes(serialization.Encoding.PEM).decode("ascii")


def test_identity_entry_leaves_out_the_agents_of_a_receiver(
    runner: CliRunner, registration_env: dict[str, Any], reviewed_file: Path
) -> None:
    """The list decides nothing now, so an old file still works and any value will do."""
    for agents in (["reader"], [], "reader"):
        choices = registration_env | {"agents": agents}
        result = _invoke_registration(runner, "identity-entry", reviewed_file, choices)
        assert result.exit_code == 0, result.stderr
        assert json.loads(result.stdout) == _configured_receiver(registration_env)


@pytest.mark.parametrize(
    ("input_change", "message"),
    [
        pytest.param(b'{"name":', _STDIN_ERROR, id="malformed"),
        pytest.param(b"\xff", _STDIN_ERROR, id="utf8"),
        pytest.param(b'{"name":"first","name":"second"}', _STDIN_ERROR, id="repeat-outer"),
        pytest.param(
            b'{"door":{"erasure":true,"erasure":false}}', _STDIN_ERROR, id="repeat-nested"
        ),
        pytest.param(b"[]", _STDIN_ERROR, id="non-object"),
        pytest.param(b"null", _STDIN_ERROR, id="null-object"),
        pytest.param("missing-issuer", _DEPLOYMENT_SHAPE, id="missing"),
        pytest.param({"unsupported": "withheld"}, _DEPLOYMENT_SHAPE, id="extra"),
        pytest.param({"auth": "signed"}, _DEPLOYMENT_SHAPE, id="auth"),
        pytest.param({"audience": "records"}, _DEPLOYMENT_SHAPE, id="audience"),
        pytest.param({"channel_scoped": False}, _DEPLOYMENT_SHAPE, id="channel-scoped"),
        pytest.param({"requester_meta": True}, _DEPLOYMENT_SHAPE, id="requester"),
        pytest.param({"wake_tools": []}, _DEPLOYMENT_SHAPE, id="wake-tools"),
        pytest.param({"door": {"tools": []}}, _DEPLOYMENT_SHAPE, id="inner-tools"),
        pytest.param({"door": {"cannot_undo": []}}, _DEPLOYMENT_SHAPE, id="inner-warnings"),
        pytest.param({"door": None}, _DEPLOYMENT_SHAPE, id="null-door"),
        pytest.param({"door": []}, _DEPLOYMENT_SHAPE, id="non-object-door"),
        pytest.param({"ca_certificate": None}, _DEPLOYMENT_RECEIVER, id="null-ca"),
        pytest.param({"ca_certificate": "withheld-pem"}, _DEPLOYMENT_RECEIVER, id="invalid-ca"),
        pytest.param(
            {"ca_certificate": "-----BEGIN PRIVATE KEY-----\nwithheld-pem"},
            _DEPLOYMENT_RECEIVER,
            id="private-key",
        ),
        pytest.param({"name": "withheld example"}, _DEPLOYMENT_RECEIVER, id="name"),
        pytest.param({"url": "http://withheld.example/mcp"}, _DEPLOYMENT_RECEIVER, id="url"),
        pytest.param(
            {"url": "https://withheld.example/mcp?secret=value"},
            _DEPLOYMENT_RECEIVER,
            id="query-url",
        ),
        pytest.param({"issuer": " "}, _DEPLOYMENT_RECEIVER, id="blank-issuer"),
        pytest.param({"issuer": " withheld"}, _DEPLOYMENT_RECEIVER, id="padded-issuer"),
        pytest.param({"workspaces": ["withheld:19"]}, _DEPLOYMENT_MEMBERS, id="workspace"),
        pytest.param({"workspaces": "discord:19"}, _DEPLOYMENT_MEMBERS, id="workspace-scalar"),
        pytest.param({"workspaces": []}, _DEPLOYMENT_MEMBERS, id="no-workspace"),
        pytest.param(
            {"workspaces": ["discord:19", "discord:19"]}, _DEPLOYMENT_MEMBERS, id="two-workspaces"
        ),
        pytest.param({"door": {"erasure": "false"}}, _PERMISSION_TYPE, id="string-permission"),
        pytest.param({"door": {"personal_claims": 1}}, _PERMISSION_TYPE, id="integer-permission"),
        pytest.param({"door": {"private_answers": None}}, _PERMISSION_TYPE, id="null-permission"),
        pytest.param({"door": {"fourth": False}}, _DEPLOYMENT_SHAPE, id="permission-extra"),
        pytest.param(
            {"door": {"fourth": True}, "workspaces": []},
            _DEPLOYMENT_SHAPE,
            id="shape-before-workspaces",
        ),
        pytest.param(
            {"workspaces": [], "name": "!"}, _DEPLOYMENT_MEMBERS, id="workspaces-before-name"
        ),
        pytest.param(
            {"url": "http://withheld.example/mcp", "door": {"erasure": "false"}},
            _DEPLOYMENT_RECEIVER,
            id="receiver-before-permission",
        ),
        pytest.param(
            {"name": "!", "door": {"private_answers": None}},
            _DEPLOYMENT_RECEIVER,
            id="name-before-permission",
        ),
        pytest.param("public-certificate", None, id="public-ca"),
        pytest.param({}, None, id="omission"),
        pytest.param({"door": {}}, None, id="empty-door"),
        *[
            pytest.param(
                {
                    "door": {
                        "erasure": deletion,
                        "personal_claims": personal,
                        "private_answers": private,
                    }
                },
                None,
                id=f"permissions-{int(deletion)}{int(personal)}{int(private)}",
            )
            for deletion, personal, private in product((False, True), repeat=3)
        ],
    ],
)
def test_identity_entry_deployment_input(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    registration_env: dict[str, Any],
    reviewed_file: Path,
    public_certificate: str,
    input_change: dict[str, Any] | str | bytes,
    message: str | None,
) -> None:
    choices = dict(registration_env)
    if input_change == "missing-issuer":
        del choices["issuer"]
    elif input_change == "public-certificate":
        choices["ca_certificate"] = public_certificate
    elif isinstance(input_change, dict):
        choices.update(input_change)
    if message is not None:
        monkeypatch.delenv("DAIMON_DATABASE__URL")
    result = _invoke_registration(
        runner,
        "identity-entry",
        reviewed_file,
        choices,
        stdin=input_change if isinstance(input_change, bytes) else None,
    )

    if message is not None:
        _assert_registration_refusal(result, 2, message)
    else:
        assert result.exit_code == 0, result.stderr
        expected = _configured_receiver(choices)
        for key in ("erasure", "personal_claims", "private_answers"):
            if expected["door"].get(key) is False:
                del expected["door"][key]
        assert json.loads(result.stdout) == expected
        if input_change == "public-certificate":
            assert public_certificate in json.loads(result.stdout)["ca_certificate"]
            assert "BEGIN CERTIFICATE" not in result.stderr


@pytest.mark.parametrize(
    ("case", "message", "commands"),
    [
        ("settings", _SETTINGS_ERROR, ("identity-entry", "identity-check-tools")),
        (
            "invalid-partition",
            "The combined server list is invalid. Check its names, audiences and bearer assignments.",
            ("identity-entry", "identity-check-tools"),
        ),
        ("ordinary-selection", _ORDINARY_SERVER, ("identity-check-tools",)),
        ("missing-selection", _NO_RECEIVER, ("identity-check-tools",)),
        ("exact-selection", _NO_RECEIVER, ("identity-check-tools",)),
        ("ordinary-name", _NAME_IN_USE, ("identity-entry",)),
        ("door-name", _NAME_IN_USE, ("identity-entry",)),
        ("ordinary-audience", _NAME_IN_USE, ("identity-entry",)),
        ("trusted", _TRUSTED, ("identity-entry", "identity-check-tools")),
        ("missing-root", _PUBLIC_ADDRESS, ("identity-entry", "identity-check-tools")),
        ("root-user", _PUBLIC_ADDRESS, ("identity-entry", "identity-check-tools")),
        ("root-query", _PUBLIC_ADDRESS, ("identity-entry", "identity-check-tools")),
        ("root-fragment", _PUBLIC_ADDRESS, ("identity-entry", "identity-check-tools")),
        ("http", None, ("identity-entry", "identity-check-tools")),
        ("http-personal", _PERMISSION, ("identity-entry", "identity-check-tools")),
        ("channel-scope", _NO_SIGNED_READS, ("identity-check-tools",)),
        ("no-read", _NO_SIGNED_READS, ("identity-check-tools",)),
        ("ordinary-upstream", _ADDRESS, ("identity-entry", "identity-check-tools")),
        ("ordinary-local", _ADDRESS, ("identity-entry", "identity-check-tools")),
        ("management", _ADDRESS, ("identity-entry", "identity-check-tools")),
        ("watch", _ADDRESS, ("identity-entry", "identity-check-tools")),
        ("oauth", _ADDRESS, ("identity-entry", "identity-check-tools")),
        ("own-local", _ADDRESS, ("identity-entry", "identity-check-tools")),
        ("other-local", _ADDRESS, ("identity-entry", "identity-check-tools")),
        ("other-upstream", _ADDRESS, ("identity-entry", "identity-check-tools")),
        ("other-ineligible", _ADDRESS, ("identity-entry", "identity-check-tools")),
        ("normalized", _ADDRESS, ("identity-entry", "identity-check-tools")),
        ("indeterminate", _ADDRESS, ("identity-entry", "identity-check-tools")),
    ],
    ids=lambda value: value if isinstance(value, str) and " " not in value else "",
)
def test_identity_entry_and_check_eligibility(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    registration_env: dict[str, Any],
    reviewed_file: Path,
    case: str,
    message: str | None,
    commands: tuple[str, ...],
) -> None:
    choices = dict(registration_env)
    ordinary = _ordinary_receiver()
    other: list[dict[str, Any]] = []
    configured: dict[str, Any] = {}
    selected = "records"
    if case == "settings":
        monkeypatch.setenv("DAIMON_DATABASE__URL", "withheld-settings-value")
        ordinary["routine_claims"] = True
    elif case == "invalid-partition":

        def damaged_settings() -> Settings:
            settings = load_settings(_env_file=None)
            # Simulate mutation after the loader separated ordinary servers from doors.
            door = DoorServer.model_validate(_configured_receiver(choices))
            settings.mcp_identity.servers.append(door)
            return settings

        monkeypatch.setattr(mcp_registration, "load_settings", damaged_settings)
    elif case == "ordinary-selection":
        selected = "archive"
    elif case == "exact-selection":
        selected = " records "
    elif case == "ordinary-name":
        ordinary["name"] = "records"
    elif case == "door-name":
        other.append(_configured_receiver(choices))
    elif case == "ordinary-audience":
        ordinary["audience"] = "records"
    elif case == "trusted":
        monkeypatch.setenv("DAIMON_TOOL_SAFETY__TRUSTED_ANNOTATIONS", '["records"]')
        monkeypatch.delenv("DAIMON_MCP__PUBLIC_URL")
    elif case == "missing-root":
        monkeypatch.delenv("DAIMON_MCP__PUBLIC_URL")
        configured["channel_scoped"] = True
    elif case in ("root-user", "root-query", "root-fragment", "http", "http-personal"):
        roots = {
            "root-user": "https://withheld:withheld@gateway.example/mcp",
            "root-query": "https://gateway.example/mcp?withheld",
            "root-fragment": "https://gateway.example/mcp#withheld",
            "http": "http://gateway.example/mcp",
            "http-personal": "http://gateway.example/mcp",
        }
        monkeypatch.setenv("DAIMON_MCP__PUBLIC_URL", roots[case])
        if case == "http-personal":
            choices["door"] = {"personal_claims": True}
    elif case == "channel-scope":
        configured["channel_scoped"] = True
        ordinary["url"] = _RECEIVER_MCP
    elif case == "no-read":
        configured["door"] = _reviewed_document(_REVIEWED_TOOLS[1:], _REVIEWED_WARNINGS)
    elif case == "ordinary-upstream":
        ordinary["url"] = _RECEIVER_MCP
    elif case == "ordinary-local":
        choices["url"] = "https://gateway.example/mcp-identity/archive"
    elif case == "management":
        choices["url"] = _PUBLIC_MCP
    elif case == "watch":
        monkeypatch.setenv(
            "DAIMON_WATCHES__POLLABLE_TOOLS",
            json.dumps(
                [
                    {
                        "server": _RECEIVER_MCP,
                        "tool": "find_record",
                        "credential": "owner",
                        "returns_chat": False,
                    }
                ]
            ),
        )
    elif case == "oauth":
        monkeypatch.setenv(
            "DAIMON_MCP_OAUTH__CLIENTS",
            json.dumps(
                [
                    {
                        "authorization_server_host": "signin.example",
                        "mcp_servers": [_RECEIVER_MCP],
                        "client_id": "withheld-client",
                        "client_secret": "withheld-secret",
                    }
                ]
            ),
        )
    elif case == "own-local":
        choices["url"] = "https://gateway.example/mcp-identity/records"
    elif case in ("other-local", "other-upstream", "other-ineligible"):
        other_url = "https://spare.example/mcp" if case == "other-local" else _RECEIVER_MCP
        spare = {**choices, "name": "spare", "url": other_url}
        other.append(_configured_receiver(spare, channel_scoped=case == "other-ineligible"))
        if case == "other-local":
            choices["url"] = "https://gateway.example/mcp-identity/spare"
    elif case == "normalized":
        ordinary["url"] = "https://RECORDS.example.:443/a/../%6dcp/"
    elif case == "indeterminate":
        ordinary["url"] = "https://archive.example:withheld/mcp"

    target = _configured_receiver(choices, **configured)
    for command in commands:
        servers = [ordinary, *other]
        if command == "identity-check-tools" and case not in ("missing-selection",):
            servers.append(target)
        _configure_receivers(monkeypatch, *servers)
        result = _invoke_registration(runner, command, reviewed_file, choices, name=selected)

        if message is not None:
            _assert_registration_refusal(result, 2 if message == _SETTINGS_ERROR else 1, message)
        else:
            assert result.exit_code == 0, result.stderr
            if command == "identity-entry":
                assert json.loads(result.stdout) == target
            else:
                assert result.stdout == _expected_check(target)


@pytest.mark.parametrize(
    ("case", "entry_expected", "check_expected"),
    [
        ("distinct", None, None),
        ("existing-local", _ADDRESS, _ADDRESS),
        ("existing-personal-key", _PRESERVATION, None),
        ("existing-personal-hub", _PRESERVATION, None),
        ("target-personal-address", _PERMISSION, _PERMISSION),
        ("old-on-new-off", _PRESERVATION, None),
        ("old-off-new-on", _PERMISSION, _PERMISSION),
        ("both-on", _PERMISSION, _PERMISSION),
        ("both-off", None, None),
        ("distinct-opt-ins", None, None),
        ("old-target", _PRESERVATION, None),
        ("old-ineligible-for-reads", _PRESERVATION, None),
        ("target-own-mcp", _PERMISSION, _PERMISSION),
        ("target-ordinary", _PERMISSION, _PERMISSION),
        ("target-uncertain", _PERMISSION, _PERMISSION),
        ("unrelated-old-unavailable", None, None),
        ("target-padded-issuer", None, _PERMISSION),
        ("canonical-workspace", None, None),
        ("zero-padded-workspace", _PERMISSION, _PERMISSION),
        ("other-workspace-one", _PERMISSION, _PERMISSION),
        ("other-workspace-two", _PERMISSION, _PERMISSION),
        ("zero-padded-without-personal", None, None),
        ("other-workspace-one-without-personal", None, None),
        ("other-workspace-two-without-personal", None, None),
        ("private-answers", None, None),
    ],
    ids=lambda value: value if isinstance(value, str) and " " not in value else "",
)
def test_identity_entry_preserves_destinations(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    registration_env: dict[str, Any],
    reviewed_file: Path,
    case: str,
    entry_expected: str | None,
    check_expected: str | None,
) -> None:
    ordinary = _ordinary_receiver()
    choices = dict(registration_env)
    old = {**choices, "name": "spare", "url": "https://spare.example/mcp"}
    old_fields: dict[str, Any] = {}
    configured: dict[str, Any] = {}

    if case in ("distinct", "existing-personal-hub"):
        monkeypatch.setenv("DAIMON_HUB__PUBLIC_URL", "https://signin.example")
        monkeypatch.setenv("DAIMON_HUB__DISCORD_CLIENT_ID", "withheld-client")
        monkeypatch.setenv("DAIMON_HUB__DISCORD_CLIENT_SECRET", "withheld-client-secret")
    if case == "distinct":
        old["door"] = {"personal_claims": True, "erasure": True}
        ordinary = _ordinary_receiver(
            auth="bearer",
            issuer="",
            audience="",
            agents=["reader"],
            workspaces=choices["workspaces"],
        )
        monkeypatch.setenv("DAIMON_MCP_IDENTITY__BEARERS", '{"archive":"withheld-bearer"}')
    elif case == "existing-local":
        choices["url"] = "https://gateway.example/mcp-identity/spare/"
    elif case in ("existing-personal-key", "existing-personal-hub"):
        old["door"] = {"personal_claims": True}
        choices["url"] = (
            "https://gateway.example/personal/discord/mcp-identity/19/spare"
            if case == "existing-personal-key"
            else "https://signin.example/discord/mcp-identity/19/spare"
        )
    elif case == "target-personal-address":
        choices["door"] = {"personal_claims": True}
        ordinary["url"] = "https://gateway.example/personal/discord/mcp-identity/19/records"
    elif case in (
        "old-on-new-off",
        "old-off-new-on",
        "both-on",
        "both-off",
        "old-ineligible-for-reads",
    ):
        choices["url"] = "https://spare.example/other-mcp"
        if case in ("old-on-new-off", "both-on", "old-ineligible-for-reads"):
            old["door"] = {"erasure": True}
        if case in ("old-off-new-on", "both-on"):
            choices["door"] = {"erasure": True}
        if case == "old-ineligible-for-reads":
            old_fields["channel_scoped"] = True
    elif case == "distinct-opt-ins":
        old["door"] = choices["door"] = {"erasure": True}
    elif case == "old-target":
        old["door"] = {"erasure": True}
        choices["url"] = "https://spare.example/daimon/v1/erasure"
    elif case == "target-own-mcp":
        choices["url"] = "https://records.example/daimon/v1/erasure"
        choices["door"] = {"erasure": True}
    elif case in ("target-ordinary", "target-uncertain"):
        choices["door"] = {"erasure": True}
        if case == "target-ordinary":
            ordinary["url"] = "https://records.example/daimon/v1/erasure"
        else:
            # The address is valid for reads. The other door's origin cannot be used for deletion.
            old["url"] = "https://%61rchive.example/mcp"
    elif case == "unrelated-old-unavailable":
        old["door"] = {"erasure": True}
        old["issuer"] = " withheld-issuer "
    elif case == "target-padded-issuer":
        configured["issuer"] = " withheld-issuer "
        choices["door"] = {"erasure": True}
    elif case == "canonical-workspace":
        choices["door"] = {"personal_claims": True}
    elif case.startswith(("zero-padded", "other-workspace")):
        choices["workspaces"] = [
            "discord:019"
            if case.startswith("zero-padded")
            else "slack:T19"
            if case.startswith("other-workspace-one")
            else "teams:19"
        ]
        if not case.endswith("without-personal"):
            choices["door"] = {"personal_claims": True}
    elif case == "private-answers":
        choices["door"] = {"private_answers": True}

    old_receiver = _configured_receiver(old, **old_fields)
    target = _configured_receiver(choices, **configured)
    _configure_receivers(monkeypatch, ordinary, old_receiver)
    before = os.environ["DAIMON_MCP_IDENTITY__SERVERS"]
    proposals: list[Settings] = []
    if case == "distinct":
        preserve = mcp_registration.preserve_registrations

        def observe_proposal(current: Settings, proposed: Settings) -> None:
            preserve(current, proposed)
            proposals.append(proposed)

        monkeypatch.setattr(mcp_registration, "preserve_registrations", observe_proposal)
    entry = _invoke_registration(runner, "identity-entry", reviewed_file, choices)

    if entry_expected is None:
        assert entry.exit_code == 0, entry.stderr
        assert json.loads(entry.stdout) == _configured_receiver(choices)
        assert _OTHER_RECEIVERS + _OFFLINE_LIMIT in entry.stderr
        assert os.environ["DAIMON_MCP_IDENTITY__SERVERS"] == before
    else:
        _assert_registration_refusal(entry, 1, entry_expected)

    if case == "distinct":
        (proposed,) = proposals
        current = load_settings(_env_file=None)
        original = current.mcp_identity
        combined = proposed.mcp_identity
        assert combined.ordinary_servers == original.ordinary_servers
        assert combined.doors == (*original.doors, DoorServer.model_validate(target))
        assert combined.bearers.keys() == original.bearers.keys() == {"archive"}
        assert combined.bearers == original.bearers

        (registration,) = eligible_door_registrations(current)
        assert registration.name == "spare"
        assert registration in eligible_door_registrations(proposed)
        (personal,) = personal_registrations(current)
        assert personal.registration == registration
        assert personal.key_url == "https://gateway.example/personal/discord/mcp-identity/19/spare"
        assert personal.hub_url == "https://signin.example/discord/mcp-identity/19/spare"
        assert personal in personal_registrations(proposed)

        workspaces = frozenset({"discord:19"})
        (route,) = erasure_receivers(original.doors, workspaces=workspaces)
        assert route in erasure_receivers(combined.doors, workspaces=workspaces)
        (old_door,) = original.doors
        work = mcp_registration.deletion_work(old_door)
        destination = erasure_destination(current, work=work)
        assert destination == (old_door, "https://spare.example:443/daimon/v1/erasure")
        assert erasure_destination(proposed, work=work) == destination

    _configure_receivers(monkeypatch, ordinary, old_receiver, target)
    check = _invoke_registration(runner, "identity-check-tools", reviewed_file, choices)
    if check_expected is None:
        assert check.exit_code == 0, check.stderr
        assert check.stdout == _expected_check(target)
        assert check.stderr == ""
    else:
        _assert_registration_refusal(check, 1, check_expected)


@pytest.mark.parametrize(
    "case",
    [
        "one",
        "plural",
        "missing-read",
        "renamed-and-reordered",
        "unsafe",
        "permissions",
        "legacy",
        "warning",
        "both-notices",
        "incomplete",
        "offline",
    ],
)
def test_identity_entry_and_check_output(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    registration_env: dict[str, Any],
    reviewed_file: Path,
    case: str,
) -> None:
    choices = dict(registration_env)
    target = _configured_receiver(choices)
    counts = (
        "Checked 3 tools. 1 only reads. 1 makes changes. 1 always needs a person.\n"
        "1 change cannot be undone.\n"
    )
    tool_count = "3 tools"
    if case in ("one", "plural"):
        reviewed = (
            {"tools": [["find_record", "read"]], "cannot_undo": []}
            if case == "one"
            else {
                "tools": [
                    ["find_record", "read"],
                    ["view_record", "read"],
                    ["edit_record", "write"],
                    ["change_record", "write"],
                    ["review_record", "needs_a_person"],
                    ["remove_record", "needs_a_person"],
                ],
                "cannot_undo": ["remove_record", "change_record"],
            }
        )
        reviewed_file.write_text(json.dumps(reviewed), encoding="utf-8")
        target = _configured_receiver(choices, reviewed=reviewed)
        if case == "one":
            counts = "Checked 1 tool. 1 only reads. 0 make changes. 0 always need a person.\n0 changes cannot be undone.\n"
            tool_count = "1 tool"
        else:
            counts = "Checked 6 tools. 2 only read. 2 make changes. 2 always need a person.\n2 changes cannot be undone.\n"
            tool_count = "6 tools"
    cases_with_differences = {"missing-read", "renamed-and-reordered", "unsafe"}
    if case in cases_with_differences:
        if case == "missing-read":
            reviewed_file.write_text(
                json.dumps(_reviewed_document((*_REVIEWED_TOOLS, ("view_record", "read")))),
                encoding="utf-8",
            )
            expected = _expected_differences(missing='["view_record"]')
        elif case == "renamed-and-reordered":
            target["door"] = {
                "tools": [
                    ["remove_record", "needs_a_person"],
                    ["view_record", "read"],
                    ["find_record", "write"],
                ],
                "cannot_undo": ["find_record"],
            }
            expected = _expected_differences(
                missing='["change_record"]',
                extra='["view_record"]',
                kinds='["find_record"]',
                warnings='["find_record", "remove_record"]',
            )
        else:
            reviewed = {
                "tools": [
                    ["find_record", "read"],
                    ["https://withheld.example/missing", "write"],
                    ["withheld@example.invalid", "write"],
                ],
                "cannot_undo": ["withheld@example.invalid"],
            }
            reviewed_file.write_text(json.dumps(reviewed), encoding="utf-8")
            target["door"] = {
                "tools": [
                    ["find_record", "read"],
                    ["withheld@example.invalid", "needs_a_person"],
                    ["withheld:unsafe-extra", "write"],
                ],
                "cannot_undo": [],
            }
            expected = _expected_differences(
                missing='["reviewed tool 2"]',
                extra='["configured tool 3"]',
                kinds='["reviewed tool 3"]',
                warnings='["reviewed tool 3"]',
            )
        _configure_receivers(monkeypatch, target)
        result = _invoke_registration(runner, "identity-check-tools", reviewed_file, choices)
        assert result.exit_code == 1, result.stderr
        assert result.stdout == expected
        assert result.stderr == ""
        return

    if case == "permissions":
        _configure_receivers(monkeypatch, target)
        plain = _invoke_registration(runner, "identity-check-tools", reviewed_file, choices)
        assert plain.exit_code == 0, plain.stderr
        _configure_receivers(monkeypatch, {**target, "door": {**target["door"], "erasure": True}})
        deletion = _invoke_registration(runner, "identity-check-tools", reviewed_file, choices)
        assert deletion.exit_code == 0, deletion.stderr
        assert deletion.stdout == plain.stdout == _expected_check(target)
        _configure_receivers(
            monkeypatch, {**target, "door": {**target["door"], "private_answers": True}}
        )
        private_target = {**target, "door": {**target["door"], "private_answers": True}}
        private = _invoke_registration(runner, "identity-check-tools", reviewed_file, choices)
        assert private.exit_code == 0, private.stderr
        assert private.stdout == _expected_check(private_target)
        assert private.stdout != plain.stdout, "private answers affect the registration digest"
        assert plain.stderr == deletion.stderr == private.stderr == ""
        return

    ordinary = _ordinary_receiver()
    notices = ""
    if case in ("legacy", "both-notices"):
        ordinary.update(name="withheld-legacy-server", routine_claims=True, wake_claims=True)
        notices += _LEGACY_NOTICE
    if case in ("warning", "both-notices"):
        # The real loader warns once about an obsolete profile in a supplied manifest.
        from daimon.core.turn import runtime_manifest

        runtime_manifest._warn_selfhosted_rows.cache_clear()
        manifest = reviewed_file.with_name("withheld-manifest.json")
        manifest.write_text('[{"profile":"selfhosted.loop"}]', encoding="utf-8")
        monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(manifest))
        notices += _WARNING_NOTICE
    if case == "incomplete":

        def fail_read(*args: object, **kwargs: object) -> bytes:
            raise RuntimeError("withheld-exception-material")

        monkeypatch.setattr(Path, "read_bytes", fail_read)
    if case == "offline":
        import socket

        import asyncpg
        from daimon.adapters.cli.commands import mcp as mcp_cmd
        from daimon.core import mcp_identity

        def forbid_boundary(*args: object, **kwargs: object) -> None:
            pytest.fail(
                "offline registration reached a runtime, database, network or signing boundary"
            )

        monkeypatch.setattr(mcp_cmd, "build_runtime", forbid_boundary)
        monkeypatch.setattr(CliRuntime, "__init__", forbid_boundary)
        monkeypatch.setattr("daimon.core.db.create_async_engine", forbid_boundary)
        monkeypatch.setattr("sqlalchemy.ext.asyncio.create_async_engine", forbid_boundary)
        monkeypatch.setattr("sqlalchemy.engine.Engine.__init__", forbid_boundary)
        monkeypatch.setattr(asyncpg, "connect", forbid_boundary)
        monkeypatch.setattr(AsyncSession, "connection", forbid_boundary)
        monkeypatch.setattr(socket.socket, "connect", forbid_boundary)
        monkeypatch.setattr(httpx.Client, "__init__", forbid_boundary)
        monkeypatch.setattr(httpx.AsyncClient, "__init__", forbid_boundary)
        monkeypatch.setattr(mcp_identity.IdentitySigner, "__init__", forbid_boundary)
        monkeypatch.setattr(pyjwt, "encode", forbid_boundary)

    _configure_receivers(monkeypatch, ordinary)
    entry = _invoke_registration(runner, "identity-entry", reviewed_file, choices)
    if case == "incomplete":
        _assert_registration_refusal(entry, 2, _INCOMPLETE)
    else:
        assert entry.exit_code == 0, entry.stderr
        expected = {
            **target,
            "door": {**target["door"], "cannot_undo": sorted(target["door"]["cannot_undo"])},
        }
        assert json.loads(entry.stdout) == expected
        digest = registration_digest(DoorServer.model_validate(target))
        assert entry.stderr == (
            notices
            + counts
            + "Account deletion: off. Personal reads: off. Private answer comparison: off.\n"
            + f"Registration digest: {digest}\n"
            + "Nothing was stored. Review this entry before adding it to the server list.\n"
            + _OTHER_RECEIVERS
            + _OFFLINE_LIMIT
        )
    _configure_receivers(monkeypatch, ordinary, target)
    if case in ("warning", "both-notices"):
        runtime_manifest._warn_selfhosted_rows.cache_clear()
    try:
        check = _invoke_registration(runner, "identity-check-tools", reviewed_file, choices)
    finally:
        if case in ("warning", "both-notices"):
            runtime_manifest._warn_selfhosted_rows.cache_clear()
    if case == "incomplete":
        _assert_registration_refusal(check, 2, _INCOMPLETE)
    else:
        assert check.exit_code == 0, check.stderr
        assert check.stdout == _expected_check(target, tool_count)
        assert check.stderr == notices


@pytest.mark.parametrize(
    ("case", "fault"),
    [
        ("entry", "ok"),
        ("check", "ok"),
        ("differences", "ok"),
        ("malformed", "ok"),
        ("settings", "ok"),
        ("usage", "ok"),
        *product(("entry", "check"), ("write", "flush", "pipe")),
        ("differences", "flush"),
        ("entry-help", "pipe"),
        ("check-help", "pipe"),
        ("entry", "stderr"),
        ("notice", "stderr"),
        ("check-notice", "stderr"),
        ("refusal", "stderr"),
        ("malformed", "stderr"),
        ("settings", "stderr"),
        ("usage", "stderr"),
        ("check-usage", "stderr"),
        ("entry", "both"),
    ],
)
def test_identity_entry_and_check_process(
    monkeypatch: pytest.MonkeyPatch,
    registration_env: dict[str, Any],
    reviewed_file: Path,
    case: str,
    fault: str,
) -> None:
    # Each case pays the installed CLI's cold import cost to verify process shutdown.
    executable = Path(sys.executable).with_name("daimon")
    choices = registration_env
    target = _configured_receiver(choices)
    ordinary = _ordinary_receiver(name="withheld-ordinary")
    if case in ("notice", "check-notice"):
        ordinary.update(routine_claims=True, wake_claims=True)
    if case in ("check", "differences", "check-help", "check-notice", "check-usage"):
        if case == "differences":
            target["door"]["cannot_undo"] = []
        _configure_receivers(monkeypatch, ordinary, target)
        args = ["identity-check-tools", "records", str(reviewed_file)]
        stdin = ""
    else:
        _configure_receivers(monkeypatch, ordinary)
        args = ["identity-entry", str(reviewed_file)]
        stdin = json.dumps(choices)
        if case == "malformed":
            stdin = '{"withheld":'
        elif case == "settings":
            monkeypatch.setenv("DAIMON_DATABASE__URL", "withheld-settings-value")
        elif case == "refusal":
            _configure_receivers(monkeypatch, ordinary, target)
    if case in ("usage", "check-usage"):
        args.append("--withheld=withheld-secret")
    elif case in ("entry-help", "check-help"):
        args = [args[0], "--help"]

    with ExitStack() as stack:
        stdout = subprocess.PIPE
        stderr = subprocess.PIPE
        if fault in ("write", "flush"):
            # A read-only descriptor rejects writes. Unbuffered output fails on write.
            # Both reports fit in the default buffer, so buffered output fails on flush.
            if fault == "write":
                monkeypatch.setenv("PYTHONUNBUFFERED", "1")
            else:
                monkeypatch.delenv("PYTHONUNBUFFERED", raising=False)
            stdout = stack.enter_context(reviewed_file.open("rb")).fileno()
        elif fault in ("pipe", "stderr", "both"):
            # Close the reader before starting the child. No scheduling race or sleep.
            read_fd, write_fd = os.pipe()
            os.close(read_fd)
            broken = stack.enter_context(os.fdopen(write_fd, "wb")).fileno()
            if fault in ("pipe", "both"):
                stdout = broken
            if fault in ("stderr", "both"):
                stderr = broken
        result = subprocess.run(
            [str(executable), "mcp", *args],
            input=stdin,
            encoding="utf-8",
            stdout=stdout,
            stderr=stderr,
            check=False,
            timeout=30,
        )

    if fault != "ok":
        observed = (result.stdout or "") + (result.stderr or "")
        assert result.returncode == 2, (result.returncode, observed)
        assert "Traceback" not in observed
        assert "Exception ignored" not in observed
        assert "withheld" not in observed
        assert "Nothing was stored." not in observed
        assert "The server was not contacted." not in observed
        if fault in ("write", "flush", "pipe"):
            assert result.stderr == _INCOMPLETE + "\n"
            assert result.stdout is None
        elif fault == "stderr":
            assert result.stderr is None
            if case == "entry":
                assert result.stdout == json.dumps(target, sort_keys=True, indent=2) + "\n"
            else:
                assert result.stdout == ""
        else:
            assert fault == "both"
            assert result.stdout is None and result.stderr is None
        return

    if case == "entry":
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == target
        assert result.stderr.endswith(_OTHER_RECEIVERS + _OFFLINE_LIMIT)
    elif case == "check":
        assert result.returncode == 0, result.stderr
        assert result.stdout == _expected_check(target)
        assert result.stderr == ""
    elif case == "differences":
        assert result.returncode == 1, result.stderr
        assert result.stdout == _expected_differences(warnings='["remove_record"]')
        assert result.stderr == ""
    else:
        refusal = {
            "malformed": _STDIN_ERROR,
            "settings": _SETTINGS_ERROR,
            "usage": "Use daimon mcp identity-entry FILE",
        }[case]
        assert result.returncode == 2, click.unstyle(result.stderr)
        assert click.unstyle(result.stderr) == refusal + "\n"
        assert result.stdout == ""
