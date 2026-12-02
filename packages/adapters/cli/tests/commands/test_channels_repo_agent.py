"""`daimon channels repo-agent`: the agent that keeps its repos in a room with outside people."""

from __future__ import annotations

import uuid
from io import StringIO
from typing import Any, cast

import click
import pytest
import typer
from daimon.adapters.cli import main as main_mod
from daimon.adapters.cli.commands import channels_repo_agent as cmd
from daimon.core.authz import Subject
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.repo_agent_rooms import RepoAgentRefused, set_repo_agent
from daimon.core.stores.channel_changes import list_changes
from rich.console import Console
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import build_cli_runtime

pytestmark = pytest.mark.no_cli_local_seed

GUILD = "g1"


def _console() -> Console:
    return Console(file=StringIO(), force_terminal=False, highlight=False, width=200)


def _out(console: Console) -> str:
    return cast(StringIO, console.file).getvalue()


async def _stored(db: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> dict[str, Any]:
    """The policy as stored, before any reader fills in defaults."""
    async with db() as session:
        stored = (
            await session.execute(
                text("SELECT policy FROM tenant_access_policies WHERE tenant_id = :tenant"),
                {"tenant": tenant_id},
            )
        ).scalar_one_or_none()
    return {} if stored is None else cast(dict[str, Any], stored)


async def test_set_list_and_clear_an_approval(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant = await provision_tenant(db_session_factory, platform="discord", workspace_id=GUILD)
    rt = build_cli_runtime(db_session_factory)

    async def agent_id(*_a: object, name: str, **_k: object) -> str | None:
        return {"client-agent": "agent_client"}.get(name)

    async def repos(_rt: object, _tenant: uuid.UUID, ma_agent_id: str) -> list[str]:
        return {"agent_client": ["acme/app", "pymc-labs/acme-work"]}.get(ma_agent_id, [])

    monkeypatch.setattr(cmd, "find_agent_id_cached", agent_id)
    monkeypatch.setattr(cmd, "_repos", repos)
    answers: list[bool] = [False]
    monkeypatch.setattr(cmd.typer, "confirm", lambda *_a, **_k: answers.pop())

    async def approve(channel: str, *, yes: bool = False, console: Console | None = None) -> None:
        await cmd.repo_agent_set(
            rt=rt,
            console=console or _console(),
            guild_id=GUILD,
            channel_id=channel,
            agent_name="client-agent",
            confirm=yes,
        )

    declined = _console()
    with pytest.raises(typer.Exit):
        await approve("100", console=declined)
    assert "acme/app" in _out(declined) and "pymc-labs/acme-work" in _out(declined)
    assert "people outside the team included" in _out(declined)
    assert "Nothing was changed." in _out(declined)
    assert "repo_agent_rooms" not in await _stored(db_session_factory, tenant.tenant_id)

    await approve("100", yes=True)
    assert (await _stored(db_session_factory, tenant.tenant_id))["repo_agent_rooms"] == {
        "100": "agent_client"
    }
    listing = _console()
    await cmd.repo_agent_list(rt=rt, console=listing, guild_id=GUILD)
    assert "100" in _out(listing) and "agent_client" in _out(listing) and "2" in _out(listing)

    async with db_session_factory() as session:
        changes = await list_changes(session, tenant_id=tenant.tenant_id, channel_id="100")
    assert [(c.setting, c.before, c.after, c.surface) for c in changes] == [
        ("repo_agent", None, "agent_client", "cli")
    ]

    await approve("101", yes=True)
    await cmd.repo_agent_clear(rt=rt, console=_console(), guild_id=GUILD, channel_id="100")
    cleared = _console()
    await cmd.repo_agent_clear_all(rt=rt, console=cleared, guild_id=GUILD)
    assert "1 approval(s) cleared." in _out(cleared)
    assert "repo_agent_rooms" not in await _stored(db_session_factory, tenant.tenant_id), (
        "the way back: a build without approvals reads the policy only when the key is absent"
    )


async def test_only_the_operator_can_approve(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await provision_tenant(db_session_factory, platform="discord", workspace_id=GUILD)
    for subject in (
        Subject(is_admin=True),
        Subject(is_admin=True, platform_user_id="u1"),
        Subject(is_admin=True, via_agent_key=True),
    ):
        with pytest.raises(RepoAgentRefused):
            await set_repo_agent(
                db_session_factory,
                tenant_id=tenant.tenant_id,
                platform="discord",
                channel_id="100",
                ma_agent_id="agent_client",
                subject=subject,
                surface="chat",
            )
    assert "repo_agent_rooms" not in await _stored(db_session_factory, tenant.tenant_id)


def test_the_repo_agent_commands_hang_off_channels() -> None:
    root = typer.main.get_command(main_mod.app)
    assert isinstance(root, click.Group)
    channels = root.commands["channels"]
    assert isinstance(channels, click.Group)
    group = channels.commands["repo-agent"]
    assert isinstance(group, click.Group)
    assert set(group.commands) == {"set", "clear", "list"}
