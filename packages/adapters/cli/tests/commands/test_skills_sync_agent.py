"""CLI integration tests for `daimon skills sync-agent`.

Patterns enforced:
- `_parse_repo_arg` is a pure function — synchronous parametric tests.
- The pipeline test calls `_sync_agent_impl` directly via the
  `http_client` injection seam (no `httpx` monkey-patching).
- Real Postgres via `db_session_factory`; transport-level fake
  `AsyncAnthropic` via `MARouter`; no `model_construct`, no `AsyncMock`.
- `typer.testing.CliRunner` exercises the no-repos error path only —
  it exits before the runtime/network layer.
"""

from __future__ import annotations

from io import StringIO
from typing import cast

import httpx
import pytest
from anthropic import AsyncAnthropic
from cryptography.fernet import Fernet
from daimon.adapters.cli.commands.skills import (
    _parse_repo_arg,  # pyright: ignore[reportPrivateUsage]
    skills_app,
    sync_agent,
)
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core.config import GithubAppSettings, Settings
from daimon.core.specs import SkillRepo
from daimon.core.stores.identity import get_or_create_cli_principal
from daimon.testing import make_tarball
from daimon.testing.builders import skill_listed
from daimon.testing.factories import make_tenant
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from pydantic import SecretStr
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner

# ---------------------------------------------------------------------------
# _parse_repo_arg — pure function
# ---------------------------------------------------------------------------


def test_parse_repo_arg_bare_url_defaults_to_main_branch() -> None:
    spec = _parse_repo_arg("https://github.com/o/r")
    assert spec == SkillRepo(url="https://github.com/o/r", branch="main", path="", split=False), (
        "bare URL should default to branch=main, empty path, split=False"
    )


def test_parse_repo_arg_extracts_branch_from_at_suffix() -> None:
    spec = _parse_repo_arg("https://github.com/o/r@dev")
    assert spec.branch == "dev", "branch must be parsed from @suffix"
    assert spec.url == "https://github.com/o/r"


def test_parse_repo_arg_extracts_branch_and_path() -> None:
    spec = _parse_repo_arg("https://github.com/o/r@dev#skills")
    assert spec.branch == "dev"
    assert spec.path == "skills", "subdirectory path must come from #suffix"
    assert spec.url == "https://github.com/o/r"


def test_parse_repo_arg_split_flag_alone() -> None:
    spec = _parse_repo_arg("https://github.com/o/r?split")
    assert spec.split is True, "?split must enable split mode"
    assert spec.branch == "main"
    assert spec.url == "https://github.com/o/r"


def test_parse_repo_arg_branch_and_split_combined() -> None:
    spec = _parse_repo_arg("https://github.com/o/r@main?split")
    assert spec.branch == "main"
    assert spec.split is True
    assert spec.url == "https://github.com/o/r"


# ---------------------------------------------------------------------------
# Helpers — runtime + settings stubs
# ---------------------------------------------------------------------------


class _FakeCli:
    local_user = "testuser"


class _FakeCrypto:
    def __init__(self, keys: tuple[SecretStr, ...]) -> None:
        self.keys = keys


class _FakeSettings:
    def __init__(self, fernet_key: bytes) -> None:
        self.cli = _FakeCli()
        self.crypto = _FakeCrypto(keys=(SecretStr(fernet_key.decode("utf-8")),))
        self.github_app = GithubAppSettings()


def _make_rt(
    db_session_factory: async_sessionmaker[AsyncSession],
    anthropic_client: AsyncAnthropic,
    fernet_key: bytes,
) -> CliRuntime:
    rt = object.__new__(CliRuntime)
    object.__setattr__(rt, "settings", cast(Settings, _FakeSettings(fernet_key)))
    object.__setattr__(rt, "anthropic", anthropic_client)
    object.__setattr__(rt, "sessionmaker", db_session_factory)
    return rt


# ---------------------------------------------------------------------------
# _sync_agent_impl — integration test against real Postgres + fakes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("upload", "said"),
    [
        (
            httpx.Response(
                200,
                json=skill_listed(id="sk_new", display_title="anything").model_dump(mode="json"),
            ),
            "synced (new)",
        ),
        (
            httpx.Response(400, json={"error": {"message": "[/v1/skills] refused it"}}),
            "[/v1/skills] refused it",
        ),
    ],
    ids=["uploaded", "an error that reads as markup"],
)
@pytest.mark.asyncio
async def test_sync_agent_impl_proceeds_without_pat_for_public_repo(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    upload: httpx.Response,
    said: str,
) -> None:
    """No GitHub credential row is PAT-optional: the public repo is still fetched
    (no Authorization header) and its skill syncs. get_pat resolves to None and
    the orchestrator proceeds rather than raising."""
    tenant = await make_tenant(db_session)
    await get_or_create_cli_principal(db_session, tenant_id=tenant.id, os_user="testuser")
    await db_session.commit()

    fernet_key = Fernet.generate_key()

    tarball = make_tarball({"r-main/SKILL.md": b"---\nname: r\ndescription: d\n---\nbody"})
    fetched_with_auth: list[bool] = []

    def _serve_tarball(req: httpx.Request) -> httpx.Response:
        fetched_with_auth.append("authorization" in req.headers)
        return httpx.Response(200, content=tarball)

    github_http = httpx.AsyncClient(transport=httpx.MockTransport(_serve_tarball))

    router = MARouter()
    router.add("POST", r"/v1/skills", lambda _req, _m: upload)
    router.add("GET", r"/v1/skills", lambda _req, _m: list_response([]))
    router.add("GET", r"/v1/agents", lambda _req, _m: list_response([]))
    anthropic_client = build_fake_anthropic(router.dispatch)

    rt = _make_rt(db_session_factory, anthropic_client, fernet_key)
    buf = StringIO()
    console = Console(file=buf, force_terminal=False, highlight=False, width=400)

    await sync_agent(
        rt=rt,
        console=console,
        agent_name="test-agent",
        repos=[SkillRepo(url="https://github.com/o/r", branch="main")],
        http_client=github_http,
    )

    assert fetched_with_auth == [False], (
        "public repo must be fetched without an Authorization header when no PAT is seeded"
    )
    assert said in buf.getvalue(), "the upload is reached without a PAT, and its answer is shown"


# ---------------------------------------------------------------------------
# Typer-level test: no --repo flag exits before any network use
# ---------------------------------------------------------------------------


def test_skills_sync_agent_command_errors_when_no_repos_provided(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Invoking the subcommand without --repo exits with code 2 and a helpful message.

    Sets the env vars `load_settings()` requires so we exercise the no-repos
    guard, not a Settings validation crash.
    """
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://x:y@localhost/z")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "test")
    runner = CliRunner()
    result = runner.invoke(skills_app, ["sync-agent", "test-agent"])
    assert result.exit_code == 2, (
        f"missing --repo must exit with code 2, got {result.exit_code}; stdout={result.stdout!r}"
    )
    assert "No repositories provided" in result.stdout, (
        f"error message must mention missing repos; got {result.stdout!r}"
    )
