"""`daimon tenants leave discord <id>`: the bot leaves and the workspace is archived."""

from __future__ import annotations

from decimal import Decimal
from io import StringIO
from typing import cast

import httpx
import pytest
import typer
from daimon.adapters.cli.commands.tenants import tenants_leave
from daimon.core.config import AllowedWorkspacesSettings, DiscordSettings
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.errors import StoreError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores import tenant_ledger
from daimon.core.stores.tenants import get_tenant, set_provision_status
from daimon.core.workspace_admission import AllowedWorkspaces, WorkspaceNotAllowed
from daimon.testing.settings_mock import bare_settings
from pydantic import SecretStr
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import build_cli_runtime

pytestmark = pytest.mark.no_cli_local_seed

_GUILD = "930000001"
_LISTED = "930000002"


def _rt(db: async_sessionmaker[AsyncSession], *, listed: tuple[str, ...] | None = (_LISTED,)):
    settings = bare_settings().model_copy(
        update={
            "discord": DiscordSettings(bot_token=SecretStr("bot-secret")),
            "allowed_workspaces": AllowedWorkspacesSettings(discord=listed),
        }
    )
    return build_cli_runtime(db, settings=settings)


def _console() -> Console:
    return Console(file=StringIO(), force_terminal=False, highlight=False, width=160)


def _out(console: Console) -> str:
    return cast(StringIO, console.file).getvalue()


class _Discord:
    """A stand-in for Discord's REST API.

    The answers are DOCUMENTED, not observed: `DELETE /users/@me/guilds/{id}` answers 204
    when the bot leaves and 404 for a server it is not in, and `GET /guilds/{id}` answers
    with the server's `id` and `name`. A real 204 would remove the bot from a server, so it
    is not observed. The safe probe is `DELETE /users/@me/guilds/<id the bot is not in>`,
    which should answer 404; it has not been run.
    """

    def __init__(self, leave_status: int = 204) -> None:
        self.requests: list[httpx.Request] = []
        self.leave_status = leave_status

    def transport(self) -> httpx.MockTransport:
        def handle(request: httpx.Request) -> httpx.Response:
            self.requests.append(request)
            if request.method == "DELETE":
                return httpx.Response(self.leave_status)
            return httpx.Response(200, json={"id": _GUILD, "name": "Old Server"})

        return httpx.MockTransport(handle)

    @property
    def left(self) -> list[httpx.Request]:
        return [r for r in self.requests if r.method == "DELETE"]


async def _workspace(db: async_sessionmaker[AsyncSession], guild_id: str = _GUILD) -> None:
    result = await provision_tenant(
        db, platform="discord", workspace_id=guild_id, signup_credit=Decimal("10")
    )
    async with db() as session, session.begin():
        await tenant_ledger.insert_entry(
            session,
            tenant_id=result.tenant_id,
            delta_usd=Decimal("-2.50"),
            reason="manual",
            idempotency_key="spend",
        )


async def _archived_at(db: async_sessionmaker[AsyncSession], guild_id: str = _GUILD):
    async with db() as session:
        row = await get_tenant(
            session, derive_tenant_uuid(platform="discord", workspace_id=guild_id)
        )
    assert row is not None
    return row.archived_at


async def _leave(rt, discord: _Discord, *, confirm: str | None, guild_id: str = _GUILD) -> Console:
    console = _console()
    await tenants_leave(
        rt=rt,
        console=console,
        platform="discord",
        external_id=guild_id,
        confirm_id=confirm,
        transport=discord.transport(),
    )
    return console


async def test_the_bot_leaves_and_the_workspace_is_archived_after_the_id_is_confirmed(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _workspace(db_session_factory)
    discord = _Discord()
    console = await _leave(_rt(db_session_factory), discord, confirm=_GUILD)

    [leave] = discord.left
    assert leave.url.path.endswith(f"/users/@me/guilds/{_GUILD}")
    assert leave.headers["Authorization"] == "Bot bot-secret"
    assert await _archived_at(db_session_factory) is not None
    shown = _out(console)
    for fact in ("Old Server", _GUILD, "$7.50", "Routines: 0", "Last use: never"):
        assert fact in shown
    assert "bot-secret" not in shown


async def test_a_wrong_id_changes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _workspace(db_session_factory)
    discord = _Discord()
    with pytest.raises(typer.Exit):
        await _leave(_rt(db_session_factory), discord, confirm="Old Server")
    assert discord.left == []
    assert await _archived_at(db_session_factory) is None


async def test_a_server_on_the_list_is_refused(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _workspace(db_session_factory, _LISTED)
    discord = _Discord()
    with pytest.raises(StoreError, match="allowed list"):
        await _leave(_rt(db_session_factory), discord, confirm=_LISTED, guild_id=_LISTED)
    assert discord.requests == []
    assert await _archived_at(db_session_factory, _LISTED) is None


async def test_without_a_list_every_server_is_allowed_so_nothing_is_left(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _workspace(db_session_factory)
    discord = _Discord()
    with pytest.raises(StoreError, match="DAIMON_ALLOWED_WORKSPACES__DISCORD"):
        await _leave(_rt(db_session_factory, listed=None), discord, confirm=_GUILD)
    assert discord.requests == []


async def test_a_name_is_not_an_id(db_session_factory: async_sessionmaker[AsyncSession]) -> None:
    discord = _Discord()
    with pytest.raises(typer.BadParameter):
        await _leave(_rt(db_session_factory), discord, confirm="x", guild_id="Old Server")
    assert discord.requests == []


async def test_a_server_the_bot_already_left_is_still_archived(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _workspace(db_session_factory)
    console = await _leave(_rt(db_session_factory), _Discord(leave_status=404), confirm=_GUILD)
    assert await _archived_at(db_session_factory) is not None
    assert "was not in the server" in _out(console)


async def test_a_refusal_from_discord_archives_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _workspace(db_session_factory)
    with pytest.raises(StoreError, match="HTTP 403"):
        await _leave(_rt(db_session_factory), _Discord(leave_status=403), confirm=_GUILD)
    assert await _archived_at(db_session_factory) is None


async def test_an_archived_workspace_keeps_its_archive_time_and_cannot_come_back(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _workspace(db_session_factory)
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=_GUILD)
    await set_provision_status(db_session_factory, tenant_id=tenant_id, archive=True)
    before = await _archived_at(db_session_factory)
    await _leave(_rt(db_session_factory), _Discord(), confirm=_GUILD)
    assert await _archived_at(db_session_factory) == before
    # The running bot, with the same list, cannot bring it back.
    with pytest.raises(WorkspaceNotAllowed):
        await provision_tenant(
            db_session_factory,
            platform="discord",
            workspace_id=_GUILD,
            allowed=AllowedWorkspaces(discord=frozenset({_LISTED})),
        )


async def test_a_server_with_no_workspace_record_is_left_without_claiming_an_archive(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    discord = _Discord()
    console = await _leave(_rt(db_session_factory), discord, confirm=_GUILD)
    assert len(discord.left) == 1
    shown = _out(console)
    assert "Workspace record: none" in shown
    assert "the bot left the server" in shown
    assert "archived" not in shown.replace("Archived:", "")
