"""`daimon sources start | publish | status`: copy a Discord server for Demo chat.

`start` reads the server's rooms through Discord's own address with the deployment's bot
token (`DAIMON_DISCORD__BOT_TOKEN`) and starts an unreadable copy; `publish` makes it readable
at once, each room from the end of its own copy; `status` says where each source stands, with
no request to Discord. Every line printed lives in `daimon.data.sources.words`. A server's copy
lives in the server's own workspace (`discord_workspace`), so with `--guild` that is the
workspace, and a `--tenant` naming another is refused before anything is opened. Without
`--guild`, `status` takes `--tenant`'s workspace.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.flags import GUILD_OPTION, JSON_OPTION, TENANT_OPTION, TenantLast
from daimon.adapters.cli.tenant import TenantSelector, discover_tenant, resolve_tenant_override
from daimon.core.config import Settings, load_settings
from daimon.core.data_store.open import open_data_store
from daimon.core.db import build_engine, build_session_factory
from daimon.core.errors import DaimonError
from daimon.core.ids import TenantId
from daimon.core.ma_identity import discord_workspace
from daimon.data.sources import words
from daimon.data.sources.commands import (
    Place,
    publish,
    start,
    status,
    status_json,
    status_text,
)
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncEngine

sources_app = typer.Typer(
    help="Copy a Discord server for Demo chat: start, publish, status.", cls=TenantLast
)
console = Console(highlight=False, soft_wrap=True)

_EXCLUDE = typer.Option(
    "--exclude", help="A room to leave out, by name or id. Repeat for more rooms."
)
_GUILD_NEEDED = typer.Option(..., "--guild", help="The Discord server's id.")


class NoDataStore(DaimonError):
    """The deployment names no data store."""


class WrongWorkspace(DaimonError):
    """`--tenant` names a workspace that is not the `--guild` server's own."""


def _say(lines: list[str]) -> None:
    for line in lines:
        console.print(line, markup=False)


@asynccontextmanager
async def _engines(settings: Settings) -> AsyncIterator[tuple[AsyncEngine, AsyncEngine]]:
    main = build_engine(str(settings.database.url), pool_size=2, max_overflow=2)
    try:
        store = await open_data_store(settings, main)
        if store is None:
            raise NoDataStore("Demo chat's copy needs DAIMON_DATA_STORE__URL")
        try:
            yield main, store
        finally:
            await store.dispose()
    finally:
        await main.dispose()


def _selector(tenant: str | None, guild: str | None) -> TenantSelector:
    """The server's own workspace when `--guild` names one, refusing a `--tenant` that names
    another; else `--tenant`'s, else the local one."""
    if guild is None:
        return TenantSelector(tenant_id=tenant)
    own = discord_workspace(guild)
    if tenant is not None and not _names(tenant, own):
        raise WrongWorkspace(words.wrong_workspace(guild, own, tenant))
    return TenantSelector(guild_id=guild)


def _names(tenant: str, workspace: uuid.UUID) -> bool:
    try:
        return uuid.UUID(tenant) == workspace
    except ValueError:
        return False


async def _tenant(main: AsyncEngine, settings: Settings, selector: TenantSelector) -> TenantId:
    sessions = build_session_factory(
        main,
        crypto_keys=tuple(k.get_secret_value() for k in settings.crypto.keys),
        allow_plaintext=settings.crypto.allow_plaintext,
    )
    async with sessions() as session, session.begin():
        override = await resolve_tenant_override(session, selector)
        return TenantId(await discover_tenant(session, override=override))


async def run_start(tenant: str | None, guild: str, exclude: list[str]) -> None:
    selector = _selector(tenant, guild)
    settings = load_settings()
    async with _engines(settings) as (main, store):
        place = Place(await _tenant(main, settings, selector), guild)
        _say(await start(settings, place, store, exclude))


async def run_publish(tenant: str | None, guild: str, *, complete: bool = False) -> None:
    selector = _selector(tenant, guild)
    settings = load_settings()
    async with _engines(settings) as (main, store):
        place = Place(await _tenant(main, settings, selector), guild)
        _say(await publish(settings, place, store, complete=complete))


async def run_status(tenant: str | None, guild: str | None, *, as_json: bool) -> None:
    selector = _selector(tenant, guild)
    settings = load_settings()
    async with _engines(settings) as (main, store):
        place = Place(await _tenant(main, settings, selector), guild)
        found = await status(settings, place, store)
    if as_json:
        console.print(status_json(found), markup=False)
    else:
        _say(status_text(place, found))


@sources_app.command("start")
def start_command(
    guild: Annotated[str, _GUILD_NEEDED],
    exclude: Annotated[list[str] | None, _EXCLUDE] = None,
    tenant: Annotated[str | None, TENANT_OPTION] = None,
) -> None:
    """Start copying the server, unreadable until you publish it. Again: change what is left out."""
    run_cli(run_start(tenant, guild, exclude or []), console=console)


@sources_app.command("publish")
def publish_command(
    guild: Annotated[str, _GUILD_NEEDED],
    tenant: Annotated[str | None, TENANT_OPTION] = None,
) -> None:
    """Let people read the server's copy: each room reads once its own copy has ended."""
    run_cli(run_publish(tenant, guild), console=console)


@sources_app.command("status")
def status_command(
    guild: Annotated[str | None, GUILD_OPTION] = None,
    tenant: Annotated[str | None, TENANT_OPTION] = None,
    as_json: Annotated[bool, JSON_OPTION] = False,
) -> None:
    """Where each copied server stands, and what Discord holds back."""
    run_cli(run_status(tenant, guild, as_json=as_json), console=console)
