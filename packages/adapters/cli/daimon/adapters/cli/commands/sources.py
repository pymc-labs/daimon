"""`daimon sources start | publish | status | retire | resume | purge | word-handling | scrub |
review | approve-delete | retry | clear-stop`: copy a Discord server for Demo chat.

`start` reads the server's rooms through Discord's own address with the deployment's bot
token (`DAIMON_DISCORD__BOT_TOKEN`) and starts an unreadable copy; `publish` makes it readable
at once, each room from the end of its own copy; `status` says where each source stands, with
no request to Discord. `retire` stops a copy, `resume` copies a retired one again from the
start, and `purge --confirm <number>` deletes a retired one for good; `word-handling` changes
how the copy's words are matched by a search; `scrub --user <id>` takes a person's name and
account out of the copied days and keeps their messages. `review` lists the days the copy
holds because Discord no longer shows them, `approve-delete --set` removes exactly those,
`retry --room` asks again about a room Discord refused too often, and
`clear-stop --credential` clears the stop of a refused bot token once another is in place.
None of the commands after `start` asks Discord or reads Demo chat. Every line printed lives
in `daimon.data.sources.words`. A server's copy lives in the server's own workspace
(`discord_workspace`), so with `--guild` that is the workspace, and a `--tenant` naming
another is refused before anything is opened. Without
`--guild`, `status` takes `--tenant`'s workspace.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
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
from daimon.data.sources import lifecycle, words
from daimon.data.sources.commands import (
    Place,
    publish,
    start,
    status,
    status_json,
    status_text,
)
from daimon.data.sources.review import approve, clear, retry, review
from daimon.data.sources.scrub import scrub
from daimon.data.sources.word_handling import WordHandling, change_word_handling
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncEngine

sources_app = typer.Typer(
    help="Copy a Discord server for Demo chat: start, publish, status, retire, resume, purge, "
    "word-handling, scrub, review, approve-delete, retry, clear-stop.",
    cls=TenantLast,
)
console = Console(highlight=False, soft_wrap=True)

_EXCLUDE = typer.Option(
    "--exclude", help="A room to leave out, by name or id. Repeat for more rooms."
)
_GUILD_NEEDED = typer.Option(..., "--guild", help="The Discord server's id.")
_USER = typer.Option(..., "--user", help="The Discord user id of the person to scrub.")
_CONFIRM = typer.Option(
    "--confirm", help="The number `purge` showed for this server, to purge it for good."
)
_SET = typer.Option(..., "--set", help="The code `review` showed for the held days.")
_ROOM = typer.Option(..., "--room", help="The room's id, as `status` showed it.")
_CREDENTIAL = typer.Option(
    ..., "--credential", help="The bot token's 16-character code, as `status` showed it."
)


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


type Act = Callable[[AsyncEngine, TenantId], Awaitable[list[str]]]
"""A lifecycle command on the store, in the server's workspace."""


async def run_lifecycle(tenant: str | None, guild: str, act: Act) -> None:
    """`retire`, `resume` or `purge` (`act`); a line it says while it runs is printed then."""
    selector = _selector(tenant, guild)
    settings = load_settings()
    async with _engines(settings) as (main, store):
        lines = await act(store, await _tenant(main, settings, selector))
    _say(lines)


def _say_now(line: str) -> None:
    console.print(line, markup=False)


async def run_clear_stop(credential: str) -> None:
    """`clear-stop`: on the deployment's store, in no workspace."""
    settings = load_settings()
    current = None if settings.discord is None else settings.discord.bot_token
    async with _engines(settings) as (_, store):
        lines = await clear(store, credential, current)
    _say(lines)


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


@sources_app.command("retire")
def retire_command(
    guild: Annotated[str, _GUILD_NEEDED],
    tenant: Annotated[str | None, TENANT_OPTION] = None,
) -> None:
    """Stop the server's copy: nobody can read it and it stops copying."""
    run_cli(
        run_lifecycle(tenant, guild, lambda store, ws: lifecycle.retire(store, ws, guild)),
        console=console,
    )


@sources_app.command("resume")
def resume_command(
    guild: Annotated[str, _GUILD_NEEDED],
    tenant: Annotated[str | None, TENANT_OPTION] = None,
) -> None:
    """Copy a retired server again from the start, unreadable until you publish it."""
    run_cli(
        run_lifecycle(
            tenant, guild, lambda store, ws: lifecycle.resume(store, ws, guild, say=_say_now)
        ),
        console=console,
    )


@sources_app.command("purge")
def purge_command(
    guild: Annotated[str, _GUILD_NEEDED],
    confirm: Annotated[int | None, _CONFIRM] = None,
    tenant: Annotated[str | None, TENANT_OPTION] = None,
) -> None:
    """Delete a retired server's copy for good. Without --confirm it says what it deletes."""
    run_cli(
        run_lifecycle(
            tenant,
            guild,
            lambda store, ws: lifecycle.purge(store, ws, guild, say=_say_now, confirm=confirm),
        ),
        console=console,
    )


@sources_app.command("word-handling")
def word_handling_command(
    handling: Annotated[WordHandling, typer.Argument(help="stemmed (the default) or plain.")],
    guild: Annotated[str, _GUILD_NEEDED],
    tenant: Annotated[str | None, TENANT_OPTION] = None,
) -> None:
    """How a search matches the server's words: stemmed finds other forms of a word, plain
    only the word as written."""
    run_cli(
        run_lifecycle(
            tenant,
            guild,
            lambda store, ws: change_word_handling(store, ws, guild, handling, say=_say_now),
        ),
        console=console,
    )


@sources_app.command("scrub")
def scrub_command(
    guild: Annotated[str, _GUILD_NEEDED],
    user: Annotated[str, _USER],
    tenant: Annotated[str | None, TENANT_OPTION] = None,
) -> None:
    """Take a person's name and account out of the server's copied days, for good; their
    messages stay. Those days are hidden at once and read again with the person shown as
    "name removed"."""
    run_cli(
        run_lifecycle(tenant, guild, lambda store, ws: scrub(store, ws, guild, user)),
        console=console,
    )


@sources_app.command("review")
def review_command(
    guild: Annotated[str, _GUILD_NEEDED],
    tenant: Annotated[str | None, TENANT_OPTION] = None,
) -> None:
    """The days the copy hides and keeps because Discord no longer shows them, by room."""
    run_cli(
        run_lifecycle(tenant, guild, lambda store, ws: review(store, ws, guild)),
        console=console,
    )


@sources_app.command("approve-delete")
def approve_delete_command(
    guild: Annotated[str, _GUILD_NEEDED],
    digest: Annotated[str, _SET],
    tenant: Annotated[str | None, TENANT_OPTION] = None,
) -> None:
    """Remove the held days `review` showed. Each is read once more first, and kept if found."""
    run_cli(
        run_lifecycle(tenant, guild, lambda store, ws: approve(store, ws, guild, digest)),
        console=console,
    )


@sources_app.command("retry")
def retry_command(
    guild: Annotated[str, _GUILD_NEEDED],
    room: Annotated[str, _ROOM],
    tenant: Annotated[str | None, TENANT_OPTION] = None,
) -> None:
    """Ask Discord again for a room's days it refused too many times."""
    run_cli(
        run_lifecycle(tenant, guild, lambda store, ws: retry(store, ws, guild, room)),
        console=console,
    )


@sources_app.command("clear-stop")
def clear_stop_command(credential: Annotated[str, _CREDENTIAL]) -> None:
    """Clear the stop of a bot token Discord refused, once a new token is in place."""
    run_cli(run_clear_stop(credential), console=console)
