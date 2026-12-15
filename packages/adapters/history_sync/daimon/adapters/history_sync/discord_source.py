"""Copying a Discord server's rooms into the history store.

Each pass reads the rooms forward from where the last pass stopped, with the server's active
public threads, and writes each page of messages with the room's cursor in one transaction.
A thread's messages belong to its parent room's unit: the room's readers decide who may read
them. Private threads are never read. A room the workspace's access policy leaves out of the
copy (`excluded_room_ids`), and its threads, are never read either.

A room the bot may not read the history of is not read: Discord would answer with no
messages, which looks like an empty room. Its unit's pass is recorded as incomplete, as is
a unit a room of which answers that the bot has no access.

A pass is bounded (`Budget`): so many pages per room and per workspace, after which the unit
under way is recorded as incomplete and the next pass goes on from its cursor. It stops
between pages, and during a wait for Discord's rate limit, when the worker is told to stop.

Each message is searched in a window: the messages of one room or thread in a two-hour
bucket. The pass rebuilds the windows it changed before it ends a unit's pass.
"""

from __future__ import annotations

import asyncio
import bisect
import contextlib
import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import httpx
import structlog
from daimon.adapters.history_sync.store import ChatMessage, Writer
from daimon.core.channel_visibility import (
    DISCORD_ADMINISTRATOR,
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
    DiscordMember,
    DiscordOverwrite,
    discord_base_permissions,
    discord_channel_permissions,
)

log = structlog.get_logger(__name__)

API = "https://discord.com/api/v10"
PAGE = 100
RETRIES = 3
MAX_RETRY_WAIT_S = 60.0
WINDOW_S = 2 * 60 * 60

ORIGIN = "discord"
TEXT_ROOMS = frozenset({0, 5})  # a text room and an announcement room
THREAD_PARENTS = frozenset({0, 5, 15, 16})  # rooms whose threads are copied, forums included
PUBLIC_THREADS = frozenset({10, 11})
COPIED_TYPES = frozenset({0, 19})  # a message and a reply; not joins, pins or other notices
READ = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY

_WINDOWS = uuid.UUID("6f1d3b8e-2c4a-5e7f-9a0b-1c2d3e4f5a6b")


class ReadFailed(Exception):
    """Discord did not answer a read usefully."""

    def __init__(self, status: int, where: str) -> None:
        super().__init__(f"{where}: {status}")
        self.status = status


class RoomUnreadable(ReadFailed):
    """The bot cannot read the room (no access, or the room is gone)."""


class Stopped(Exception):
    """The worker was told to stop while it waited."""


Sleep = Callable[[float], Awaitable[object]]


class DiscordReader:
    """Discord's REST API, as the bot. A wait for Discord's rate limit ends early when
    `stop` is set (`Stopped`). `transport` and `sleep` are for tests: `sleep` replaces only
    the timer of that wait."""

    def __init__(
        self,
        token: str,
        *,
        stop: asyncio.Event | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        sleep: Sleep | None = None,
        base_url: str = API,
    ) -> None:
        self._http = httpx.AsyncClient(
            base_url=base_url,
            headers={"Authorization": f"Bot {token}"},
            transport=transport,
            timeout=20.0,
        )
        self._stop = stop or asyncio.Event()
        self._sleep = sleep
        self._me: str | None = None

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _wait(self, seconds: float) -> None:
        if self._sleep is not None:
            await self._sleep(seconds)
        else:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=seconds)
        if self._stop.is_set():
            raise Stopped

    async def _get(self, path: str, params: Mapping[str, str | int] | None = None) -> Any:  # noqa: ANN401  (Discord's JSON)
        for _ in range(RETRIES):
            response = await self._http.get(path, params=params)
            if response.status_code == 429:
                await self._wait(min(_retry_after(response), MAX_RETRY_WAIT_S))
                continue
            if response.status_code in (403, 404):
                raise RoomUnreadable(response.status_code, path)
            if response.is_error:
                raise ReadFailed(response.status_code, path)
            return response.json()
        raise ReadFailed(429, path)

    async def me(self) -> str:
        if self._me is None:
            self._me = str((await self._get("/users/@me"))["id"])
        return self._me

    async def guild(self, guild_id: str) -> dict[str, Any]:
        return dict(await self._get(f"/guilds/{guild_id}"))

    async def member(self, guild_id: str, user_id: str) -> dict[str, Any]:
        return dict(await self._get(f"/guilds/{guild_id}/members/{user_id}"))

    async def channels(self, guild_id: str) -> list[dict[str, Any]]:
        return list(await self._get(f"/guilds/{guild_id}/channels"))

    async def active_threads(self, guild_id: str) -> list[dict[str, Any]]:
        return list((await self._get(f"/guilds/{guild_id}/threads/active")).get("threads", []))

    async def messages_after(self, channel_id: str, after: str) -> list[dict[str, Any]]:
        """The next page of a room's messages after `after`, oldest first."""
        page = await self._get(f"/channels/{channel_id}/messages", {"after": after, "limit": PAGE})
        return sorted(page, key=lambda m: int(m["id"]))


def _retry_after(response: httpx.Response) -> float:
    try:
        return float(response.json().get("retry_after", 1.0))
    except (ValueError, AttributeError):
        return float(response.headers.get("retry-after", 1.0))


@dataclass(frozen=True, slots=True)
class Room:
    """A room or public thread to read, and the unit it belongs to."""

    id: str
    name: str
    unit: str
    thread_type: int | None = None


@dataclass(slots=True)
class Budget:
    """What one pass may read from one workspace, in pages."""

    room_pages: int
    workspace_pages: int
    used: int = 0

    def left(self) -> bool:
        return self.used < self.workspace_pages


def room_key(guild_id: str, channel_id: str) -> str:
    return f"discord:{guild_id}:{channel_id}"


def window_of(tenant_id: uuid.UUID, room: str, sent_at: datetime) -> uuid.UUID:
    """The search window a message is in: its room or thread, and its two-hour bucket."""
    bucket = int(sent_at.timestamp()) // WINDOW_S
    return uuid.uuid5(_WINDOWS, f"{tenant_id}|{room}|{bucket}")


def rooms_to_copy(
    guild_id: str,
    channels: Iterable[Mapping[str, Any]],
    threads: Iterable[Mapping[str, Any]],
    excluded: Iterable[str],
) -> dict[str, list[Room]]:
    """Per unit, the rooms to read: the room itself when it holds messages, and its active
    public threads. Rooms left out of the copy, and their threads, are not read."""
    left_out = set(excluded)
    parents: dict[str, Mapping[str, Any]] = {
        str(c["id"]): c
        for c in channels
        if c.get("type") in THREAD_PARENTS and str(c["id"]) not in left_out
    }
    units: dict[str, list[Room]] = {}
    for cid, c in parents.items():
        if c.get("type") in TEXT_ROOMS:
            units.setdefault(room_key(guild_id, cid), []).append(
                Room(cid, str(c.get("name") or ""), room_key(guild_id, cid))
            )
    for t in threads:
        parent = str(t.get("parent_id") or "")
        if t.get("type") not in PUBLIC_THREADS or parent not in parents:
            continue
        unit = room_key(guild_id, parent)
        units.setdefault(unit, []).append(
            Room(str(t["id"]), str(t.get("name") or ""), unit, int(t["type"]))
        )
    return units


def history_readable(
    guild: Mapping[str, Any],
    bot: Mapping[str, Any],
    bot_id: str,
    channels: Iterable[Mapping[str, Any]],
) -> frozenset[str]:
    """The rooms whose history the bot may read, by Discord's permission rule: it needs to
    view the room and read its history. A thread is read as its parent room is."""
    guild_id = str(guild["id"])
    member = DiscordMember(
        user_id=bot_id,
        role_ids=frozenset(str(r) for r in bot.get("roles", ())),
        is_owner=str(guild.get("owner_id")) == bot_id,
    )
    base = discord_base_permissions(
        member,
        guild_id=guild_id,
        role_permissions={str(r["id"]): int(r["permissions"]) for r in guild.get("roles", ())},
    )
    readable: set[str] = set()
    for c in channels:
        bits = discord_channel_permissions(
            member, guild_id=guild_id, base_permissions=base, overwrites=_overwrites(c)
        )
        if bits & DISCORD_ADMINISTRATOR or bits & READ == READ:
            readable.add(str(c["id"]))
    return frozenset(readable)


def _overwrites(channel: Mapping[str, Any]) -> list[DiscordOverwrite]:
    return [
        DiscordOverwrite(str(o["id"]), int(o["type"]), int(o["allow"]), int(o["deny"]))
        for o in channel.get("permission_overwrites", ())
    ]


def message_of(
    tenant_id: uuid.UUID, guild_id: str, room: Room, parent_name: str, raw: Mapping[str, Any]
) -> ChatMessage | None:
    """The stored form of one message, or None for a notice that is not a message."""
    if raw.get("type", 0) not in COPIED_TYPES:
        return None
    author: Mapping[str, Any] = raw.get("author") or {}
    sent_at = datetime.fromisoformat(str(raw["timestamp"]))
    edited = raw.get("edited_timestamp")
    where = room_key(guild_id, room.id)
    thread = room.thread_type is not None
    return ChatMessage(
        id=str(raw["id"]),
        unit=room.unit,
        room=where,
        thread=where if thread else None,
        sent_at=sent_at,
        author=str(author.get("id", "")),
        author_is_bot=bool(author.get("bot", False)),
        mentions=tuple(str(m["id"]) for m in raw.get("mentions", ()) if "id" in m),
        text=str(raw.get("content") or ""),
        edited_at=datetime.fromisoformat(str(edited)) if edited else None,
        deleted=False,
        part=window_of(tenant_id, where, sent_at),
        title=f"{room.name} in #{parent_name}" if thread else f"#{room.name}",
        attachments=tuple(
            str(a["filename"]) for a in raw.get("attachments", ()) if a.get("filename")
        ),
        thread_type=room.thread_type,
    )


@dataclass(slots=True)
class PassResult:
    units: int = 0
    complete: int = 0
    messages: int = 0
    windows: int = 0
    pages: int = 0
    resume: str | None = None
    """The first unit this pass did not reach, where the next pass starts."""


def _rotated(units: Sequence[str], start: str | None) -> list[str]:
    """`units` in order, starting at `start` or the next one after it."""
    order = sorted(units)
    if start is None:
        return order
    i = bisect.bisect_left(order, start)
    return order[i:] + order[:i]


async def copy_server(
    writer: Writer,
    reader: DiscordReader,
    guild_id: str,
    *,
    excluded: Iterable[str],
    clock: Callable[[], datetime],
    budget: Budget,
    stop: asyncio.Event,
    resume: str | None = None,
) -> PassResult:
    """One pass over the server, from unit `resume` on: each unit read forward from its
    cursor within `budget`, its windows rebuilt, and its pass recorded. A unit's pass is
    complete only when every room of it was read to its end."""
    started = clock()
    pass_stamp = await writer.stamp()
    guild = await reader.guild(guild_id)
    bot_id = await reader.me()
    bot = await reader.member(guild_id, bot_id)
    channels = await reader.channels(guild_id)
    readable = history_readable(guild, bot, bot_id, channels)
    units = rooms_to_copy(guild_id, channels, await reader.active_threads(guild_id), excluded)
    names = {str(c["id"]): str(c.get("name") or "") for c in channels}
    cursors = await writer.cursors()
    result = PassResult(units=len(units))
    for unit in _rotated(list(units), resume):
        if stop.is_set() or not budget.left():
            result.resume = unit
            break
        parent = unit.rsplit(":", 1)[1]
        cursor = dict(cursors.get(unit, {}))
        why: list[str] = []
        if parent not in readable:
            why.append(f"no permission to read the history of {parent}")
        for room in units[unit] if not why else ():
            if stop.is_set() or not budget.left():
                why.append("stopped" if stop.is_set() else "more to copy")
                break
            try:
                changed, finished = await _copy_room(
                    writer, reader, guild_id, room, names.get(parent, ""), cursor, budget, stop
                )
            except RoomUnreadable as err:
                why.append(f"unreadable {room.id}: {err.status}")
                log.info(
                    "history_sync.room_unreadable",
                    tenant_id=str(writer.tenant_id),
                    room_id=room.id,
                    status=err.status,
                )
                continue
            except Stopped:
                why.append("stopped")
                break
            result.messages += changed
            if finished:
                continue
            if stop.is_set():
                why.append("stopped")
                break
            why.append(f"more to copy in {room.id}")  # the unit's other rooms get their share
        result.windows += await writer.rebuild()
        await writer.end_pass(
            unit,
            pass_stamp=pass_stamp,
            complete=not why,
            started=started,
            note="; ".join(why) or None,
        )
        result.complete += not why
        if why and (stop.is_set() or not budget.left()):
            result.resume = unit  # the next pass goes on with this unit
            break
    result.pages = budget.used
    return result


async def _copy_room(
    writer: Writer,
    reader: DiscordReader,
    guild_id: str,
    room: Room,
    parent_name: str,
    cursor: dict[str, str],
    budget: Budget,
    stop: asyncio.Event,
) -> tuple[int, bool]:
    """Messages changed, and whether the room was read to its end."""
    changed = pages = 0
    while True:
        if stop.is_set() or pages >= budget.room_pages or not budget.left():
            return changed, False
        page = await reader.messages_after(room.id, cursor.get(room.id, "0"))
        pages += 1
        budget.used += 1
        if not page:
            return changed, True
        messages = [
            m
            for m in (message_of(writer.tenant_id, guild_id, room, parent_name, r) for r in page)
            if m is not None
        ]
        cursor[room.id] = str(page[-1]["id"])
        changed += await writer.write_page(
            messages, unit=room.unit, cursor=cursor, stamp=await writer.stamp()
        )
        if len(page) < PAGE:
            return changed, True
