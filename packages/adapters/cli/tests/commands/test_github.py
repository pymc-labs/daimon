"""GitHub operator command contract."""

import re
import uuid
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock

import httpx
import pytest
import pytest_asyncio
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsVault
from daimon.adapters.cli.commands import github as github_command
from daimon.adapters.cli.commands.github import (
    _grant_session_action,
    _is_legacy_repo_credential_url,
    clean_legacy_vault,
    github_app,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.session_snapshot import SessionSnapshot
from daimon.testing.shared_helpers import NOW, cred_wire
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from rich.console import Console
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner


def _plain(output: str) -> str:
    return " ".join(re.sub(r"\x1b\[[0-9;]*m", "", output).split())


def test_connect_link_requires_platform_requester_and_explains_authority() -> None:
    runner = CliRunner()
    help_result = runner.invoke(github_app, ["connect-link", "--help"])
    assert help_result.exit_code == 0
    assert "--requester" in _plain(help_result.output)
    assert "on that admin's behalf" in _plain(help_result.output)

    missing = runner.invoke(github_app, ["connect-link", "--tenant", str(uuid.uuid4())])
    assert missing.exit_code != 0
    assert "--requester" in _plain(missing.output)


@pytest.mark.asyncio
async def test_connect_link_agent_must_exist_in_tenant(monkeypatch: pytest.MonkeyPatch) -> None:
    tenant_id = uuid.uuid4()
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ma-agent")
    listed = AsyncMock(return_value=[SimpleNamespace(id="ma-agent", name="ResearchBot")])
    monkeypatch.setattr(github_command, "list_agents_by_tenant", listed)
    client = cast(AsyncAnthropic, object())
    records = cast(async_sessionmaker[AsyncSession], object())
    await github_command._require_tenant_agent(  # pyright: ignore[reportPrivateUsage]
        client, tenant_id=tenant_id, agent_id=agent_id, agent_name="ResearchBot", records=records
    )
    with pytest.raises(ValueError, match="current agent in this workspace"):
        await github_command._require_tenant_agent(  # pyright: ignore[reportPrivateUsage]
            client,
            tenant_id=tenant_id,
            agent_id=uuid.uuid4(),
            agent_name="ResearchBot",
            records=records,
        )
    with pytest.raises(ValueError, match="current agent in this workspace"):
        await github_command._require_tenant_agent(  # pyright: ignore[reportPrivateUsage]
            client, tenant_id=tenant_id, agent_id=agent_id, agent_name="OtherBot", records=records
        )
    listed.return_value = []
    with pytest.raises(ValueError, match="current agent in this workspace"):
        await github_command._require_tenant_agent(  # pyright: ignore[reportPrivateUsage]
            client,
            tenant_id=tenant_id,
            agent_id=agent_id,
            agent_name="ResearchBot",
            records=records,
        )


def test_grant_edit_rotates_only_when_app_repo_set_is_unchanged() -> None:
    snapshot = SessionSnapshot(
        ma_agent_id="agent",
        model_id="model",
        system_sha256=None,
        skills_sha256="skills",
        environment_id="env",
        github_mode="app",
        repo_urls=("https://github.com/acme/repo",),
        repo_url=None,
        repo_branch=None,
        memory_store_id=None,
        vault_id="session-vault",
        tools_sha256="tools",
        mcp_servers_sha256="mcp",
        env_sha256=None,
        agent_version=1,
        agent_name="agent",
    )
    assert _grant_session_action("add", snapshot, snapshot.repo_urls) == "rotate"
    assert _grant_session_action("remove", snapshot, snapshot.repo_urls) == "rotate"
    assert _grant_session_action("add", snapshot, ()) == "close"
    assert _grant_session_action("remove", snapshot, ()) == "close"
    assert _grant_session_action("activate", snapshot, snapshot.repo_urls) == "close"


@pytest.mark.parametrize(
    ("url", "legacy"),
    [
        ("https://github.com", True),
        ("https://github.com/", True),
        ("https://api.githubcopilot.com/mcp", False),
        ("https://github.com//", False),
        ("https://github.com/owner/repo", False),
        ("https://GitHub.com", False),
        ("http://github.com", False),
        ("https://github.com:443", False),
        ("https://github.com.example", False),
        (None, False),
    ],
)
def test_cleanup_legacy_vault_accepts_github_with_or_without_a_trailing_slash_and_nothing_else(
    url: str | None, legacy: bool
) -> None:
    """The cleanup deletes what this matches, so only the two recorded forms count."""
    assert _is_legacy_repo_credential_url(url) is legacy


@pytest_asyncio.fixture
async def cleanup_records(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """The cleanup's table: only a migration makes it, so the test schema has none."""
    async with db_session_factory.begin() as session:
        await session.execute(
            text(
                "CREATE TABLE github_legacy_vault_cleanup "
                "(tenant_id uuid, agent_id uuid, credential_id text, deleted_at timestamptz)"
            )
        )
    yield db_session_factory
    async with db_session_factory.begin() as session:
        await session.execute(text("DROP TABLE github_legacy_vault_cleanup"))


@pytest.mark.parametrize(
    ("url", "dry_run", "deleted"),
    [
        ("https://github.com", False, ["cred_recorded"]),
        ("https://github.com/", False, ["cred_recorded"]),
        ("https://github.com/", True, []),
        ("https://api.githubcopilot.com/mcp", False, None),
    ],
)
async def test_cleanup_deletes_only_the_recorded_credential_of_that_agent(
    url: str,
    dry_run: bool,
    deleted: list[str] | None,
    cleanup_records: async_sessionmaker[AsyncSession],
) -> None:
    """`deleted` is None where the cleanup must stop. The neighbours are never touched."""
    agent = uuid.uuid4()
    vaults = {"vlt_agent": f"daimon-mcp:x:{agent}", "vlt_other": f"daimon-mcp:x:{uuid.uuid4()}"}
    calls: list[str] = []

    def vault_service(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "DELETE":
            calls.append(path)
            return httpx.Response(200, json={"id": path.rsplit("/", 1)[-1], "type": "deleted"})
        if path == "/v1/vaults":
            data = [_vault(vault_id, name) for vault_id, name in vaults.items()]
        else:
            vault_id = path.split("/")[3]
            data = [
                cred_wire(cred_id=cred_id, vault_id=vault_id, mcp_server_url=target)
                for cred_id, target in (
                    ("cred_recorded", url),
                    ("cred_not_recorded", "https://github.com/"),
                )
            ]
        return httpx.Response(200, json={"data": data, "has_more": False})

    async with cleanup_records.begin() as session:
        await session.execute(
            text("INSERT INTO github_legacy_vault_cleanup VALUES (:tenant, :agent, :cred)"),
            {"tenant": uuid.uuid4(), "agent": agent, "cred": "cred_recorded"},
        )

    async def clean() -> None:
        async with build_fake_anthropic(vault_service) as anthropic:
            await clean_legacy_vault(cleanup_records, anthropic, Console(), dry_run=dry_run)

    if deleted is None:
        with pytest.raises(ValueError, match="cred_recorded is not a legacy repo credential"):
            await clean()
    else:
        await clean()

    assert calls == [f"/v1/vaults/vlt_agent/credentials/{cred}" for cred in deleted or []]
    async with cleanup_records() as session:
        marked = await session.scalar(text("SELECT deleted_at FROM github_legacy_vault_cleanup"))
    assert (marked is not None) == bool(deleted), "marked deleted only after the delete"


def _vault(vault_id: str, name: str) -> dict[str, object]:
    return BetaManagedAgentsVault(
        id=vault_id,
        type="vault",
        display_name=name,
        metadata={},
        created_at=NOW,
        updated_at=NOW,
    ).model_dump(mode="json")
