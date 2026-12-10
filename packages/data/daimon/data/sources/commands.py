"""What `daimon sources` does and prints: each command's lines, given the workspace and the
store. The command line only finds the workspace, opens the store and prints these.

`start` checks Server history before any request, then reads the server's rooms through the
planning client with the deployment's bot token; nothing is written when the server cannot be
read or an `--exclude` names no room. `publish` makes the copy readable at the copy's boundary.
`status` makes no request: it prints each source's report from the status parts
(`daimon.data.status_parts.PARTS`), or the same as JSON. `start` and `publish` refuse a source
that is retired, purging or purged, before anything else, with the step that comes next;
`lifecycle` has the commands that move a source between those states. `start` and `publish`
end by saying when nobody can read the copy because the server names no internal roles.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import httpx
from daimon.core.config import Settings
from daimon.core.errors import DaimonError
from daimon.core.ids import TenantId
from daimon.data.connectors.discord import Gone, Refused, Sleep, planning_client, wall_sleep
from daimon.data.copy import ContinueAt, CredentialStopped, FeatureOff, NotStarted, Store
from daimon.data.sources import words
from daimon.data.sources.plan import UnknownRooms, demo_chat, plan_source, start_discord_source
from daimon.data.sources.status import SourceStatus, find_source, publish_source, source_reports
from daimon.data.status import CLOSED, StatusReport
from daimon.data.status_parts import PARTS
from daimon.data.store import internal_roles_named
from pydantic import TypeAdapter
from sqlalchemy.ext.asyncio import AsyncEngine

_REPORTS: TypeAdapter[tuple[StatusReport, ...]] = TypeAdapter(tuple[StatusReport, ...])


class NoBotToken(DaimonError):
    """The deployment has no Discord bot token."""


@dataclass(frozen=True, slots=True)
class Place:
    """Where a command acts: the workspace, and the server named by `--guild`. `now` is the
    schedule's clock for what is due (the database's when None)."""

    tenant: TenantId
    guild: str | None
    now: datetime | None = None


async def start(
    settings: Settings,
    place: Place,
    store: AsyncEngine,
    exclude: list[str],
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    sleep: Sleep = wall_sleep,
) -> list[str]:
    """`start`'s lines. Server history is checked before any request; nothing is written when the
    server cannot be read or an `--exclude` names no room."""
    guild = place.guild or ""
    if (stopped := await _closed(store, place)) is not None:
        return stopped
    async with store.begin() as conn:
        on = await demo_chat(conn, settings, place.tenant)
    if not on:
        return words.off_lines(guild)
    if settings.discord is None:
        raise NoBotToken("starting a copy needs DAIMON_DISCORD__BOT_TOKEN")
    token = settings.discord.bot_token
    client = planning_client(
        Store(store, settings), place.tenant, token, transport=transport, sleep=sleep
    )
    try:
        plan = await plan_source(client, guild, exclude=exclude)
    except UnknownRooms as err:
        return words.unknown_rooms(guild, err.names)
    except (Gone, Refused):
        return words.not_in_server(guild)
    except ContinueAt as err:
        return words.wait_lines(f"{err.at:%H:%M}")
    except CredentialStopped:
        return [words.credential_refused(None)]
    finally:
        await client.aclose()
    try:
        started = await start_discord_source(store, settings, place.tenant, plan)
    except FeatureOff:
        return words.off_lines(guild)
    except NotStarted:  # stopped while the server was read
        return await _closed(store, place) or words.changed(guild, "start")
    found = await status(settings, place, store)
    readable = any(s.source == started.source and s.readable for s in found)
    plan_lines = words.plan_lines(plan, readable=readable, removed=started.removed)
    return [*plan_lines, *await _no_roles(store, place)]


async def publish(
    settings: Settings, place: Place, store: AsyncEngine, *, complete: bool = False
) -> list[str]:
    """`publish`'s lines: published, already published, the copy closed, or (with
    ``complete``, which waits for the whole copy) why not and the next step."""
    guild = place.guild or ""
    if (stopped := await _closed(store, place)) is not None:
        return stopped
    async with store.begin() as conn:
        on = await demo_chat(conn, settings, place.tenant)
    if not on:
        return words.off_lines(guild)
    before = {s.source: s.readable for s in await status(settings, place, store)}
    try:
        got = await publish_source(
            store, settings, place.tenant, guild, now=place.now, complete=complete
        )
    except FeatureOff:
        return words.off_lines(guild)
    except NotStarted:  # stopped since it was read above
        return await _closed(store, place) or words.changed(guild, "publish")
    if got is None:
        return words.not_copying(guild)
    if isinstance(got, SourceStatus):
        return words.not_published(got)
    said = words.already_published(guild) if before.get(got) else words.published(guild)
    return [*said, *await _no_roles(store, place)]


async def _no_roles(store: AsyncEngine, place: Place) -> list[str]:
    """The line that nobody can read the copy while the server names no internal roles."""
    async with store.begin() as conn:
        named = await internal_roles_named(conn, place.tenant)
    return [] if named else [words.no_internal_roles(place.guild or "")]


async def _closed(store: AsyncEngine, place: Place) -> list[str] | None:
    """What `start` and `publish` say when the server's source is retired, purging or purged;
    None when it is live or there is none."""
    guild = place.guild or ""
    found = await find_source(store, place.tenant, guild)
    if found is None or found.publication not in CLOSED:
        return None
    return words.closed(guild, found.publication)


async def status(settings: Settings, place: Place, store: AsyncEngine) -> tuple[StatusReport, ...]:
    """Each source of the workspace, or the one of `--guild`."""
    found = await source_reports(store, settings, place.tenant, PARTS, now=place.now)
    return tuple(s for s in found if place.guild is None or s.guild == place.guild)


def status_json(found: tuple[StatusReport, ...]) -> str:
    """The reports as a JSON list: each source's id, server, state, whether it is readable,
    its head and its lines (key, severity, text)."""
    return _REPORTS.dump_json(found, indent=2).decode()


def status_text(place: Place, found: tuple[StatusReport, ...]) -> list[str]:
    if not found:
        return words.not_copying(place.guild) if place.guild else [words.NOTHING_COPIED]
    return [line for s in found for line in s.render()]
