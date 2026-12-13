"""Copying a Discord server's rooms into the history store.

A room's unit is the room with its public threads: the room's readers decide who may read
them. Private threads are never read. A room the workspace's access policy leaves out of the
copy (`excluded_room_ids`), and its threads, are never read either, and what was copied of
it before is removed straight from the policy, without asking Discord.

Each pass, for each room:

1. New messages: the room and its active public threads are read forward from where the
   last pass stopped. A page of messages and the unit's state go in one transaction, so a
   pass that ends anywhere (a crash included) resumes after the last page written.
2. Archived threads: Discord's list of the room's archived public threads is read back to
   the newest one an earlier listing saw, the first time whole and then at most once an
   hour, and the threads it names are read forward like the others.
3. Edits and deletions, without a gateway connection. The last day (`Budget.recheck`) of the
   room and of each thread read this pass is read again newest first, at most
   `recheck_pages` pages a pass; a re-read that stops there goes on from where it stopped
   next pass, and the room's pass is not complete until it reaches the day's start. So a
   change to a message of the last day is seen once its re-read reaches it: within the
   pass for a room with up to `recheck_pages` pages of messages that day, within as many
   passes as it has pages over that otherwise. Every other message, archived threads' among
   them, is read again only by a rolling round (`sweep_pages` pages a pass, one room or
   thread after another): a change to it is seen within one round. A stored message a
   re-read does not return is removed with its text at once; an edit lands in place.
   Discord answers a room whose history the bot may not read with no messages, so before
   an empty answer removes anything, the room's permissions are read again.

What a room the bot can no longer read leaves: nothing searchable. The first sign (Discord
refuses a read of it, or its permissions no longer let the bot read its history) hides it
at once and keeps its copy (`no_access_since`; `gone_at` for a room Discord no longer knows).
The next pass's sign, if it confirms the first (the permissions again, or the same specific
Discord error), removes the copy; once readable again the room is copied again whole and
the mark goes when that copy reaches its end. If instead the room reads again first, the
mark goes and the copy stays. A thread is removed the same way, on a confirmed second sign.
The whole server is removed only when the server and the bot's own membership both say,
with Discord's specific errors, that the bot is out, on two passes in a row: the first
hides every room. Any other refusal or failure while the server is listed ends the pass
with nothing removed.

A pass is bounded (`Budget`): so many pages per room and per workspace, after which the unit
under way is recorded as incomplete and the next pass goes on from its state. It stops
between pages, and during any wait, when the worker is told to stop. Discord's rate limit is
kept for as long as Discord asks, across requests and workspaces (a global limit holds every
request), and waited out a minute at most a time; a server error or a dropped connection is
tried again after a short wait; after three tries the workspace's pass ends and the next
pass goes on.

Each message is searched in a window: the messages of one room or thread in a two-hour
bucket. The pass rebuilds the windows it changed before it ends a unit's pass.
"""

from __future__ import annotations

import asyncio
import bisect
import contextlib
import time
import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, cast

import httpx
import structlog
from daimon.adapters.history_sync.store import ChatMessage, MarkWhy, Read, Seen, Writer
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
WAIT_CHUNK_S = 60.0
FAILURE_WAIT_S = 2.0
WINDOW_S = 2 * 60 * 60
ARCHIVE_RESCAN = timedelta(hours=1)
DISCORD_EPOCH_MS = 1_420_070_400_000

ORIGIN = "discord"
TEXT_ROOMS = frozenset({0, 5})  # a text room and an announcement room
THREAD_PARENTS = frozenset({0, 5, 15, 16})  # rooms whose threads are copied, forums included
PUBLIC_THREADS = frozenset({10, 11})
COPIED_TYPES = frozenset({0, 19})  # a message and a reply; not joins, pins or other notices
READ = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY

_WINDOWS = uuid.UUID("6f1d3b8e-2c4a-5e7f-9a0b-1c2d3e4f5a6b")

# Discord's own error codes, in the body of a refusal.
UNKNOWN_CHANNEL = 10003
UNKNOWN_GUILD = 10004
UNKNOWN_MEMBER = 10007
MISSING_ACCESS = 50001
MISSING_PERMISSIONS = 50013

# What a sign that a room is lost rests on: its permissions read again, the bot out of the
# server, or Discord's error code; else the bare status, which never confirms a loss.
FACTS = "permissions"
SERVER = "server"
CONFIRMING = frozenset(
    {FACTS, SERVER, *(str(c) for c in (UNKNOWN_CHANNEL, MISSING_ACCESS, MISSING_PERMISSIONS))}
)
_OUT_OF_SERVER = frozenset({MISSING_ACCESS, UNKNOWN_GUILD, UNKNOWN_MEMBER})


class ReadFailed(Exception):
    """Discord did not answer a read usefully (status 0: no answer at all). `where` is the
    endpoint, `code` Discord's error code when it gave one."""

    def __init__(self, status: int, where: str, code: int | None = None) -> None:
        super().__init__(f"{where}: {status}" + (f" ({code})" if code else ""))
        self.status = status
        self.where = where
        self.code = code

    @property
    def evidence(self) -> str:
        return str(self.code) if self.code else f"status {self.status}"


class RoomUnreadable(ReadFailed):
    """Discord refused (403) or did not know (404) what was asked."""


class UnitUnreadable(RoomUnreadable):
    """The room a unit is named for may not be read: Discord refused it, or its permissions
    no longer let the bot read its history (`evidence` FACTS)."""

    def __init__(
        self, status: int, where: str, code: int | None = None, *, facts: bool = False
    ) -> None:
        super().__init__(status, where, code)
        self._facts = facts

    @property
    def evidence(self) -> str:
        return FACTS if self._facts else super().evidence


class Stopped(Exception):
    """The worker was told to stop while it waited."""


Sleep = Callable[[float], Awaitable[object]]


class DiscordReader:
    """Discord's REST API, as the bot. Any wait ends early when `stop` is set (`Stopped`).
    One reader serves every workspace, so a rate limit Discord sets holds every later
    request it covers: its route, or every route for a global limit. `transport`, `sleep`
    and `clock` are for tests: `sleep` replaces only the timer of a wait, `clock` the
    monotonic clock the limits are kept by."""

    def __init__(
        self,
        token: str,
        *,
        stop: asyncio.Event | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        sleep: Sleep | None = None,
        clock: Callable[[], float] = time.monotonic,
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
        self._clock = clock
        self._me: str | None = None
        # Per route (a path), or `*` for every route, when Discord allows a request again.
        self._held: dict[str, float] = {}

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

    async def _cool(self, path: str) -> None:
        """Wait until Discord allows a request to `path`, a minute at most a time."""
        while True:
            until = max(self._held.get(path, 0.0), self._held.get(_EVERY_ROUTE, 0.0))
            left = until - self._clock()
            if left <= 0:
                self._held.pop(path, None)
                return
            await self._wait(min(left, WAIT_CHUNK_S))

    async def _get(self, path: str, params: Mapping[str, str | int] | None = None) -> Any:  # noqa: ANN401  (Discord's JSON)
        status, wait = 0, 0.0
        for attempt in range(RETRIES):
            if wait:
                await self._wait(wait)
                wait = 0.0
            await self._cool(path)
            try:
                response = await self._http.get(path, params=params)
            except httpx.TransportError:
                status, wait = 0, FAILURE_WAIT_S * 2**attempt
                continue
            status = response.status_code
            if status == 429:
                seconds, every_route = _rate_limit(response)
                route = _EVERY_ROUTE if every_route else path
                self._held[route] = max(self._held.get(route, 0.0), self._clock() + seconds)
                continue
            if status in (403, 404):
                raise RoomUnreadable(status, path, _code(response))
            if status >= 500:
                wait = FAILURE_WAIT_S * 2**attempt
                continue
            if response.is_error:
                raise ReadFailed(status, path, _code(response))
            return response.json()
        raise ReadFailed(status, path)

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

    async def channel(self, channel_id: str) -> dict[str, Any]:
        return dict(await self._get(f"/channels/{channel_id}"))

    async def active_threads(self, guild_id: str) -> list[dict[str, Any]]:
        return list((await self._get(f"/guilds/{guild_id}/threads/active")).get("threads", []))

    async def archived_threads(
        self, channel_id: str, before: str | None
    ) -> tuple[list[dict[str, Any]], bool]:
        """A page of the room's archived public threads, most recently archived first, and
        whether there are more."""
        params: dict[str, str | int] = {"limit": PAGE}
        if before is not None:
            params["before"] = before
        page = await self._get(f"/channels/{channel_id}/threads/archived/public", params)
        return list(page.get("threads", [])), bool(page.get("has_more", False))

    async def messages_after(self, channel_id: str, after: str) -> list[dict[str, Any]]:
        """The next page of a room's messages after `after`, oldest first."""
        page = await self._get(f"/channels/{channel_id}/messages", {"after": after, "limit": PAGE})
        return sorted(page, key=lambda m: int(m["id"]))

    async def messages_before(self, channel_id: str, before: str | None) -> list[dict[str, Any]]:
        """The page of a room's messages just before `before` (the newest when None), oldest
        first."""
        params: dict[str, str | int] = {"limit": PAGE}
        if before is not None:
            params["before"] = before
        page = await self._get(f"/channels/{channel_id}/messages", params)
        return sorted(page, key=lambda m: int(m["id"]))


_EVERY_ROUTE = "*"


def _body(response: httpx.Response) -> dict[str, Any]:
    try:
        body: Any = response.json()
    except ValueError:
        return {}
    return cast(dict[str, Any], body) if isinstance(body, dict) else {}


def _code(response: httpx.Response) -> int | None:
    code = _body(response).get("code")
    return code if isinstance(code, int) and code else None


def _rate_limit(response: httpx.Response) -> tuple[float, bool]:
    """How long Discord asks to wait, from the body or else its headers, and whether the
    limit holds every route."""
    body = _body(response)
    seconds: Any = body.get("retry_after")
    if seconds is None:
        seconds = response.headers.get("retry-after") or response.headers.get(
            "x-ratelimit-reset-after"
        )
    try:
        wait = float(seconds) if seconds is not None else 1.0
    except (TypeError, ValueError):
        wait = 1.0
    every_route = (
        bool(body.get("global"))
        or response.headers.get("x-ratelimit-global", "").lower() == "true"
        or response.headers.get("x-ratelimit-scope", "").lower() == "global"
    )
    return max(wait, 0.0), every_route


def snowflake_at(when: datetime) -> int:
    """The smallest Discord id made at `when`: an id's top bits count milliseconds."""
    return max(0, int(when.timestamp() * 1000) - DISCORD_EPOCH_MS) << 22


@dataclass(frozen=True, slots=True)
class Room:
    """A room or public thread to read, and the unit it belongs to. `last` is the newest
    message id Discord names for it, when it names one."""

    id: str
    name: str
    unit: str
    thread_type: int | None = None
    last: str | None = None


@dataclass(slots=True)
class Budget:
    """What one pass may read from one workspace, in pages: forward per room and per
    workspace, and the pages read again for edits and deletions per room."""

    room_pages: int
    workspace_pages: int
    recheck_pages: int = 0
    sweep_pages: int = 0
    recheck: timedelta = timedelta(hours=24)
    used: int = 0

    def left(self) -> bool:
        return self.used < self.workspace_pages


@dataclass(slots=True)
class UnitState:
    """What the store keeps of a unit between passes (`passes.cursor`)."""

    read: dict[str, str] = field(default_factory=dict[str, str])
    """Per room or thread, the last message id read forward."""
    open: dict[str, list[Any]] = field(default_factory=dict[str, list[Any]])
    """Archived threads found whose forward read has not reached their end: name, kind."""
    sweep: list[str] | None = None
    """The room the rolling re-read is in and the id it reached."""
    archived: dict[str, str] = field(default_factory=dict[str, str])
    """The archived-thread listing: `since` (the newest archive time it has seen),
    `top`/`before` (a listing under way) and `at` (when the last one ended)."""
    copied: bool = False
    """The unit was copied to its end at least once (since it was last removed)."""
    recent: dict[str, str] = field(default_factory=dict[str, str])
    """Per room or thread, where an unfinished re-read of its last day stopped (an id)."""
    lost: dict[str, list[str]] = field(default_factory=dict[str, list[str]])
    """Per room or thread, the last pass's sign that it is lost: why, and what it rests
    on. The unit's own room is hidden meanwhile; a confirming sign removes it."""

    @classmethod
    def of(cls, token: Mapping[str, Any]) -> UnitState:
        if "read" not in token:  # the first form: room id to last id, nothing else
            return cls(read={str(k): str(v) for k, v in token.items() if isinstance(v, str)})
        sweep = token.get("sweep")
        return cls(
            read={str(k): str(v) for k, v in dict(token["read"]).items()},
            open={str(k): [str(v[0]), int(v[1])] for k, v in dict(token.get("open", {})).items()},
            sweep=[str(sweep[0]), str(sweep[1])] if sweep else None,
            archived={str(k): str(v) for k, v in dict(token.get("archived", {})).items()},
            copied=bool(token.get("copied", False)),
            recent={str(k): str(v) for k, v in dict(token.get("recent", {})).items()},
            lost={str(k): [str(v[0]), str(v[1])] for k, v in dict(token.get("lost", {})).items()},
        )

    def token(self) -> dict[str, Any]:
        return {
            "read": self.read,
            "open": self.open,
            "sweep": self.sweep,
            "archived": self.archived,
            "copied": self.copied,
            "recent": self.recent,
            "lost": self.lost,
        }

    def forget(self, room: str) -> None:
        self.read.pop(room, None)
        self.open.pop(room, None)
        self.recent.pop(room, None)
        self.lost.pop(room, None)
        if self.sweep is not None and self.sweep[0] == room:
            self.sweep = None


def room_key(guild_id: str, channel_id: str) -> str:
    return f"discord:{guild_id}:{channel_id}"


def window_of(tenant_id: uuid.UUID, room: str, sent_at: datetime) -> uuid.UUID:
    """The search window a message is in: its room or thread, and its two-hour bucket."""
    bucket = int(sent_at.timestamp()) // WINDOW_S
    return uuid.uuid5(_WINDOWS, f"{tenant_id}|{room}|{bucket}")


def _last(c: Mapping[str, Any]) -> str | None:
    last = c.get("last_message_id")
    return str(last) if last else None


def thread_room(unit: str, t: Mapping[str, Any]) -> Room | None:
    """A thread as a room to read, or None for a thread that is never copied."""
    if t.get("type") not in PUBLIC_THREADS:
        return None
    return Room(str(t["id"]), str(t.get("name") or ""), unit, int(t["type"]), _last(t))


def rooms_to_copy(
    guild_id: str,
    channels: Iterable[Mapping[str, Any]],
    threads: Iterable[Mapping[str, Any]],
    excluded: Iterable[str],
) -> dict[str, list[Room]]:
    """Per unit, the rooms to read: the room itself when it holds messages, and its active
    public threads. Every room that may hold threads is a unit, even with none active. Rooms
    left out of the copy, and their threads, are not read."""
    left_out = set(excluded)
    parents: dict[str, Mapping[str, Any]] = {
        str(c["id"]): c
        for c in channels
        if c.get("type") in THREAD_PARENTS and str(c["id"]) not in left_out
    }
    units: dict[str, list[Room]] = {}
    for cid, c in parents.items():
        unit = room_key(guild_id, cid)
        units[unit] = []
        if c.get("type") in TEXT_ROOMS:
            units[unit].append(Room(cid, str(c.get("name") or ""), unit, None, _last(c)))
    for t in threads:
        parent = str(t.get("parent_id") or "")
        if parent not in parents:
            continue
        room = thread_room(room_key(guild_id, parent), t)
        if room is not None:
            units[room.unit].append(room)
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


def _clean(value: str) -> str:
    """Postgres stores no NUL character; one would stop the room's copy at that message."""
    return value.replace("\x00", "")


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
        text=_clean(str(raw.get("content") or "")),
        edited_at=datetime.fromisoformat(str(edited)) if edited else None,
        deleted=False,
        part=window_of(tenant_id, where, sent_at),
        title=_clean(f"{room.name} in #{parent_name}" if thread else f"#{room.name}"),
        attachments=tuple(
            _clean(str(a["filename"])) for a in raw.get("attachments", ()) if a.get("filename")
        ),
        thread_type=room.thread_type,
    )


@dataclass(slots=True)
class PassResult:
    units: int = 0
    complete: int = 0
    messages: int = 0
    """Messages that changed the store: copied, edited or marked deleted."""
    removed: int = 0
    """Messages removed with a room or thread that is gone, unreadable or left out."""
    windows: int = 0
    pages: int = 0
    resume: str | None = None
    """The first unit this pass did not reach, where the next pass starts."""
    failed: str | None = None
    """Why the pass ended before it read any room, with nothing removed but what a
    confirmed sign removes."""


def _rotated(units: Sequence[str], start: str | None) -> list[str]:
    """`units` in order, starting at `start` or the next one after it."""
    order = sorted(units)
    if start is None:
        return order
    i = bisect.bisect_left(order, start)
    return order[i:] + order[:i]


def _parent(unit: str) -> str:
    return unit.rsplit(":", 1)[1]


@dataclass(slots=True)
class _Unit:
    """One unit's pass: where it reads, what it found, why it is incomplete."""

    writer: Writer
    reader: DiscordReader
    guild_id: str
    unit: str
    parent_name: str
    state: UnitState
    budget: Budget
    stop: asyncio.Event
    clock: Callable[[], datetime]
    why: list[str] = field(default_factory=list[str])
    changed: int = 0
    removed: int = 0
    rooms: dict[str, Room] = field(default_factory=dict[str, Room])
    reached: set[str] = field(default_factory=set[str])
    """Rooms and threads Discord answered a read of this pass."""
    verified: bool = False
    """The unit's room was found readable by its permissions read again this pass."""
    signs: set[str] = field(default_factory=set[str])
    """Rooms and threads a sign of loss was seen for this pass: a second is the next pass's."""

    def halted(self) -> bool:
        return self.stop.is_set() or not self.budget.left()

    def note(self, why: str) -> None:
        if why not in self.why:
            self.why.append(why)

    def note_halt(self) -> None:
        self.note("stopped" if self.stop.is_set() else "more to copy")

    def note_unfinished(self, room: str) -> None:
        if self.halted():
            self.note_halt()
        else:
            self.note(f"more to copy in {room}")  # the unit's other rooms get their share

    async def _page(
        self,
        room: Room,
        raw: Sequence[Mapping[str, Any]],
        seen: Seen | None,
        read: Read | None = None,
    ) -> None:
        messages = [
            m
            for m in (
                message_of(self.writer.tenant_id, self.guild_id, room, self.parent_name, r)
                for r in raw
            )
            if m is not None
        ]
        self.changed += await self.writer.write_page(
            messages,
            unit=self.unit,
            cursor=self.state.token(),
            stamp=await self.writer.stamp(),
            seen=seen,
            read=read,
        )

    async def observe(self, room: str, why: MarkWhy, evidence: str) -> bool:
        """A sign that `room` (the unit's own room, or one of its threads) is gone or may
        not be read. The first hides the unit's room (a thread's is only noted) and keeps
        the copy; a second in a row removes it, when it rests on the permissions, the bot
        out of the server, or the same specific Discord error as the first. Whether the
        copy was removed."""
        if room in self.signs:
            return False  # one sign a pass: the next pass confirms or lifts it
        self.signs.add(room)
        prior = self.state.lost.get(room)
        confirmed = (
            prior is not None and evidence in CONFIRMING and evidence in (FACTS, SERVER, prior[1])
        )
        unit_room = room == _parent(self.unit)
        if not confirmed:
            self.state.lost[room] = [why, evidence]
            if unit_room and await self.writer.mark_unit(self.unit, why=why):
                log.info(
                    "history_sync.room_hidden",
                    tenant_id=str(self.writer.tenant_id),
                    room_id=room,
                    why=why,
                    evidence=evidence,
                )
            return False
        if unit_room:
            self.removed += await self.writer.drop_unit(self.unit, why=why)
            self.state = UnitState()  # the copy starts again whole once it reads
        else:
            self.removed += await self.writer.drop_room(room_key(self.guild_id, room))
            self.state.forget(room)
            self.rooms.pop(room, None)
        log.info(
            "history_sync.room_removed",
            tenant_id=str(self.writer.tenant_id),
            room_id=room,
            why=why,
            evidence=evidence,
        )
        return True

    async def thread_lost(self, room: str, err: RoomUnreadable) -> None:
        """A thread that answers 403 or 404."""
        if not await self.observe(room, "gone" if err.status == 404 else "no_access", err.evidence):
            self.note(f"unreadable thread {room}: {err.status}")

    async def thread_gone(self, room: str) -> None:
        """A thread that is no longer public: nothing says who may read it, so it goes."""
        self.removed += await self.writer.drop_room(room_key(self.guild_id, room))
        self.state.forget(room)
        self.rooms.pop(room, None)
        log.info("history_sync.thread_removed", tenant_id=str(self.writer.tenant_id), room_id=room)

    async def verify_empty(self) -> None:
        """Discord answered a re-read with no messages, as it answers a room whose history
        the bot may not read. Before that answer removes anything, the unit's room's
        permissions are read again (once a pass); `UnitUnreadable` if they no longer let
        the bot read its history."""
        if self.verified:
            return
        parent = _parent(self.unit)
        try:
            guild = await self.reader.guild(self.guild_id)
            bot_id = await self.reader.me()
            bot = await self.reader.member(self.guild_id, bot_id)
            channel = await self.reader.channel(parent)
        except RoomUnreadable as err:
            raise UnitUnreadable(err.status, err.where, err.code) from err
        finally:
            self.budget.used += 3
        if parent not in history_readable(guild, bot, bot_id, [channel]):
            raise UnitUnreadable(403, f"/channels/{parent}", facts=True)
        self.verified = True

    async def ask_lost_threads(self) -> None:
        """Ask again about each thread the last pass found lost and this one did not read,
        so a second sign confirms or lifts the first a pass later."""
        for tid in [t for t in self.state.lost if t != _parent(self.unit)]:
            if tid in self.reached or tid in self.signs:
                continue
            if self.halted():
                self.note_halt()
                return
            self.budget.used += 1
            try:
                room = thread_room(self.unit, await self.reader.channel(tid))
            except RoomUnreadable as err:
                await self.thread_lost(tid, err)
                continue
            if room is None:
                await self.thread_gone(tid)
            else:
                self.state.lost.pop(tid)  # Discord answers for it again

    async def forward(self, room: Room) -> bool:
        """Read `room` forward from its last id; whether it reached its end."""
        self.rooms[room.id] = room
        after = self.state.read.get(room.id)
        if (
            after is not None
            and room.last is not None
            and int(room.last) <= int(after)
            and room.id not in self.state.lost  # a room under a sign is asked again
        ):
            return True  # Discord names no message newer than the last one read
        pages = 0
        while True:
            if self.halted() or pages >= self.budget.room_pages:
                return False
            after, asked = self.state.read.get(room.id, "0"), self.clock()
            raw = await self.reader.messages_after(room.id, after)
            self.reached.add(room.id)
            if room.id == _parent(self.unit) and self.state.lost.pop(room.id, None):
                # It reads again: the mark goes before this page, which a room marked gone
                # would refuse.
                await self.writer.clear_marks(self.unit)
            pages += 1
            self.budget.used += 1
            if not raw:
                return True
            self.state.read[room.id] = str(raw[-1]["id"])
            through = str(raw[-1]["id"]) if len(raw) == PAGE else None
            await self._page(
                room, raw, None, Read(room_key(self.guild_id, room.id), after, through, asked)
            )
            if len(raw) < PAGE:
                return True

    async def scan_archived(self) -> list[Room]:
        """New archived public threads since the last listing. Leaves a note when the listing
        did not reach its end."""
        scan = self.state.archived
        now = self.clock()
        if (
            "before" not in scan
            and "at" in scan
            and now - datetime.fromisoformat(scan["at"]) < ARCHIVE_RESCAN
        ):
            return []  # listed within the hour, and not under way
        since = datetime.fromisoformat(scan["since"]) if "since" in scan else None
        found: list[Room] = []
        pages = 0
        while True:
            if self.halted() or pages >= self.budget.room_pages:
                self.note_halt()
                return found
            threads, more = await self.reader.archived_threads(
                _parent(self.unit), scan.get("before")
            )
            pages += 1
            self.budget.used += 1
            reached = False
            for t in threads:
                meta: Mapping[str, Any] = t.get("thread_metadata") or {}
                at = str(meta.get("archive_timestamp") or "")
                if not at:
                    continue
                if since is not None and datetime.fromisoformat(at) <= since:
                    reached = True
                    break
                if "top" not in scan or datetime.fromisoformat(at) > datetime.fromisoformat(
                    scan["top"]
                ):
                    scan["top"] = at
                scan["before"] = at
                room = thread_room(self.unit, t)
                if room is not None:
                    found.append(room)
            if reached or not more or not threads:
                if "top" in scan:
                    scan["since"] = scan.pop("top")
                scan.pop("before", None)
                scan["at"] = now.isoformat()
                return found

    async def recheck(self, room: Room) -> None:
        """Read the room's last day again, newest first, within its share of pages, going
        on from where an unfinished re-read stopped: what changed lands, and what is no
        longer there is removed. Notes the unit incomplete while the day is unfinished."""
        if self.budget.recheck_pages <= 0:
            return
        start = snowflake_at(self.clock() - self.budget.recheck)
        last = self.state.read.get(room.id)
        if last is None or int(last) < start:
            self.state.recent.pop(room.id, None)
            return  # nothing of its last day was copied
        before = self.state.recent.get(room.id)
        if before is not None and int(before) <= start:
            before = None
        for _ in range(self.budget.recheck_pages):
            if self.halted():
                self.note_halt()
                return
            asked = self.clock()
            raw = await self.reader.messages_before(room.id, before)
            self.reached.add(room.id)
            self.budget.used += 1
            if not raw:
                await self.verify_empty()
            full = len(raw) == PAGE
            oldest = int(raw[0]["id"]) if raw else start
            after = max(oldest - 1, start) if full else start
            through = None if before is None else str(int(before) - 1)
            done = not full or oldest <= start
            if done:
                self.state.recent.pop(room.id, None)
            else:
                self.state.recent[room.id] = str(oldest)
            ids = tuple(str(r["id"]) for r in raw)
            await self._page(
                room, raw, Seen(room_key(self.guild_id, room.id), str(after), through, ids, asked)
            )
            if done:
                return
            before = str(oldest)
        self.note(f"more to read again in {room.id}")

    async def sweep(self) -> None:
        """Read the next pages of the rolling re-read, one room after another."""
        pages = 0
        while pages < self.budget.sweep_pages and self.state.read and not self.halted():
            rooms = sorted(self.state.read)
            if self.state.sweep is None or self.state.sweep[0] not in self.state.read:
                self.state.sweep = [rooms[0], "0"]
            room_id, after = self.state.sweep
            following = [rooms[bisect.bisect_right(rooms, room_id) % len(rooms)], "0"]
            if room_id in self.signs:  # found lost this pass: the next pass asks again
                pages += 1
                self.state.sweep = following if following[0] != room_id else None
                continue
            room = self.rooms.get(room_id)
            if room is None and room_id == _parent(self.unit):
                room = Room(room_id, self.parent_name, self.unit)
            if room is None:
                pages += 1
                self.budget.used += 1
                try:
                    room = thread_room(self.unit, await self.reader.channel(room_id))
                except RoomUnreadable as err:
                    self.state.sweep = following if following[0] != room_id else None
                    await self.thread_lost(room_id, err)
                    continue
                if room is None:  # no longer a public thread: nothing says who may read it
                    self.state.sweep = following if following[0] != room_id else None
                    await self.thread_gone(room_id)
                    continue
                self.rooms[room_id] = room
            asked = self.clock()
            raw = await self.reader.messages_after(room_id, after)
            self.reached.add(room_id)
            pages += 1
            self.budget.used += 1
            if not raw:
                await self.verify_empty()
            full = len(raw) == PAGE
            through = str(raw[-1]["id"]) if full else None
            ids = tuple(str(r["id"]) for r in raw)
            # Within the room, or on to the next room's round once this room's is done.
            self.state.sweep = [room_id, str(raw[-1]["id"])] if full else following
            seen = Seen(room_key(self.guild_id, room_id), after, through, ids, asked)
            await self._page(room, raw, seen)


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
    """One pass over the server, from unit `resume` on: each unit read within `budget`, its
    windows rebuilt, and its pass recorded. A unit's pass is complete only when every room
    and thread of it was read to its end and its last day read again to its start."""
    started = clock()
    pass_stamp = await writer.stamp()
    states = {unit: UnitState.of(token) for unit, token in (await writer.cursors()).items()}
    result = PassResult()
    left_out = frozenset(excluded)
    # A room the access policy leaves out goes first, from the policy alone: no Discord
    # answer, or failure, keeps its copy.
    for unit in sorted(u for u in states if _parent(u) in left_out):
        result.removed += await writer.drop_unit(unit, why="left_out")
        del states[unit]
        log.info("history_sync.room_removed", tenant_id=str(writer.tenant_id), why="left_out")

    def unit_of(unit: str, name: str = "") -> _Unit:
        state = states.get(unit) or UnitState()
        return _Unit(writer, reader, guild_id, unit, name, state, budget, stop, clock)

    try:
        bot_id = await reader.me()
        guild = await reader.guild(guild_id)
    except RoomUnreadable as err:
        if await _bot_out(reader, guild_id, err):
            return await _server_lost(writer, states, unit_of, result, err)
        return _failed(writer, result, err)
    except ReadFailed as err:
        return _failed(writer, result, err)
    try:
        bot = await reader.member(guild_id, bot_id)
        channels = await reader.channels(guild_id)
        active = await reader.active_threads(guild_id)
    except ReadFailed as err:  # a refusal of one listing alone removes nothing
        return _failed(writer, result, err)
    readable = history_readable(guild, bot, bot_id, channels)
    units = rooms_to_copy(guild_id, channels, active, left_out)
    names = {str(c["id"]): str(c.get("name") or "") for c in channels}
    result.removed += await _drop_vanished(writer, reader, states, units, unit_of)
    result.units = len(units)
    for unit in _rotated(list(units), resume):
        if stop.is_set() or not budget.left():
            result.resume = unit
            break
        parent = _parent(unit)
        u = unit_of(unit, names.get(parent, ""))
        if parent not in readable:
            failed = await _lose(u, UnitUnreadable(403, f"/channels/{parent}", facts=True))
        else:
            failed = await _copy_unit(u, units[unit])
        result.messages += u.changed
        result.removed += u.removed
        state = u.state
        if failed == "lost":
            if state.read or state.lost:  # nothing to keep once its copy was removed
                await writer.save_state(unit, state.token())
            await writer.end_pass(
                unit, pass_stamp=pass_stamp, complete=False, started=started, note=u.why[-1]
            )
            continue
        # A sign the room or a thread is lost goes once it reads again; a room that holds no
        # messages of its own (a forum) reads again when its permissions let it be read.
        if not any(r.id == parent for r in units[unit]):
            u.reached.add(parent)
        for room in [r for r in state.lost if r in u.reached and r not in u.signs]:
            state.lost.pop(room)
            if room == parent:
                await writer.clear_marks(unit)  # its kept copy shows again
        complete = not u.why
        if complete and not state.copied:
            state.copied = True
            await writer.clear_marks(unit)
        await writer.save_state(unit, state.token())
        result.windows += await writer.rebuild()
        await writer.end_pass(
            unit,
            pass_stamp=pass_stamp,
            complete=complete,
            started=started,
            note="; ".join(u.why) or None,
        )
        result.complete += complete
        if failed == "failed" or (u.why and (stop.is_set() or not budget.left())):
            result.resume = unit  # the next pass goes on with this unit
            break
    result.pages = budget.used
    return result


async def _bot_out(reader: DiscordReader, guild_id: str, err: RoomUnreadable) -> bool:
    """Whether the bot is out of the server: the server refused it with a specific code,
    and so does a read of the bot's own membership in it."""
    if err.code not in _OUT_OF_SERVER:
        return False
    try:
        await reader.member(guild_id, await reader.me())
    except RoomUnreadable as member:
        return member.code in _OUT_OF_SERVER
    except ReadFailed:
        return False
    return False


async def _server_lost(
    writer: Writer,
    states: Mapping[str, UnitState],
    unit_of: Callable[[str], _Unit],
    result: PassResult,
    err: RoomUnreadable,
) -> PassResult:
    """The bot is out of the server: every room is hidden, and removed when the last pass
    found the same."""
    for unit in sorted(states):
        u = unit_of(unit)
        if not await u.observe(_parent(unit), "no_access", SERVER):
            await writer.save_state(unit, u.state.token())
        result.removed += u.removed
    result.failed = "the bot is not in the server"
    log.info(
        "history_sync.server_unreadable",
        tenant_id=str(writer.tenant_id),
        status=err.status,
        code=err.code,
        units=len(states),
        removed=result.removed,
    )
    return result


def _failed(writer: Writer, result: PassResult, err: ReadFailed) -> PassResult:
    result.failed = f"Discord did not list the server: {err}"
    log.warning(
        "history_sync.server_unlisted",
        tenant_id=str(writer.tenant_id),
        status=err.status,
        code=err.code,
        where=err.where,
    )
    return result


async def _drop_vanished(
    writer: Writer,
    reader: DiscordReader,
    states: Mapping[str, UnitState],
    units: Mapping[str, list[Room]],
    unit_of: Callable[[str], _Unit],
) -> int:
    """Ask Discord about the rooms copied before and missing from the server's list, within
    the budget and until told to stop (the rest are asked next pass): one Discord no longer
    knows or refuses is a sign it is lost (`_Unit.observe`); one it still lists in this
    server as a room that is copied stays; one it lists as another kind goes."""
    removed = 0
    for unit in sorted(set(states) - set(units)):
        u = unit_of(unit)
        if u.halted():
            break
        u.budget.used += 1
        try:
            found = await reader.channel(_parent(unit))
        except RoomUnreadable as err:
            why: MarkWhy = "gone" if err.status == 404 else "no_access"
            evidence = err.evidence
        except ReadFailed:
            break  # Discord is failing: the rest are asked next pass
        else:
            if str(found.get("guild_id") or "") == unit.split(":")[1]:
                if found.get("type") in THREAD_PARENTS:
                    continue  # still there: the list missed it, and it is asked next pass
                removed += await writer.drop_unit(unit, why="left_out")  # no longer copied
                log.info(
                    "history_sync.room_removed", tenant_id=str(writer.tenant_id), why="left_out"
                )
                continue
            why, evidence = "gone", FACTS
        if not await u.observe(_parent(unit), why, evidence):
            await writer.save_state(unit, u.state.token())
        removed += u.removed
    return removed


async def _copy_unit(u: _Unit, rooms: list[Room]) -> str | None:
    """Read one unit. "lost": its room is gone or unreadable, so it was hidden or removed;
    "failed": Discord failed, so the workspace's pass ends here."""
    parent = _parent(u.unit)
    copied = u.state.copied
    try:
        for room in rooms:
            if u.halted():
                u.note_halt()
                return None
            try:
                if not await u.forward(room):
                    u.note_unfinished(room.id)
            except RoomUnreadable as err:
                if room.id == parent or isinstance(err, UnitUnreadable):
                    return await _lose(u, err)
                await u.thread_lost(room.id, err)
        if u.halted():
            u.note_halt()
        if u.why:
            return None  # archived threads wait until the rooms above are read through
        try:
            found = await u.scan_archived()
        except RoomUnreadable as err:
            return await _lose(u, err)
        for room in found:
            if room.id not in u.rooms:
                u.state.open[room.id] = [room.name, room.thread_type]
        for tid, (name, kind) in list(u.state.open.items()):
            if tid in u.rooms:
                u.state.open.pop(tid)  # active again, and read with the others
                continue
            if u.halted():
                u.note_halt()
                return None
            room = next((r for r in found if r.id == tid), Room(tid, name, u.unit, int(kind)))
            try:
                if await u.forward(room):
                    u.state.open.pop(tid)
                else:
                    u.note_unfinished(tid)
            except RoomUnreadable as err:
                if isinstance(err, UnitUnreadable):
                    return await _lose(u, err)
                await u.thread_lost(tid, err)
                if tid not in u.state.lost:  # removed: nothing left to read
                    u.state.open.pop(tid, None)
        if u.why:
            return None
        # Edits and deletions: the rooms read this pass, then the rolling re-read.
        for room in list(u.rooms.values()):
            try:
                await u.recheck(room)
            except RoomUnreadable as err:
                if room.id == parent or isinstance(err, UnitUnreadable):
                    return await _lose(u, err)
                await u.thread_lost(room.id, err)
        await u.ask_lost_threads()
        if copied:
            try:
                await u.sweep()
            except RoomUnreadable as err:
                if (
                    u.state.sweep is None
                    or u.state.sweep[0] == parent
                    or isinstance(err, UnitUnreadable)
                ):
                    return await _lose(u, err)
                await u.thread_lost(u.state.sweep[0], err)
        if u.stop.is_set():
            u.note("stopped")
    except Stopped:
        u.note("stopped")
    except ReadFailed as err:
        u.note(f"Discord did not answer: {err.status or 'no connection'}")
        log.warning(
            "history_sync.discord_failed",
            tenant_id=str(u.writer.tenant_id),
            status=err.status,
            code=err.code,
        )
        return "failed"
    return None


async def _lose(u: _Unit, err: RoomUnreadable) -> str:
    """The unit's room is gone (404), refuses the bot (403), or its permissions no longer
    let the bot read its history: hidden on the first sign, removed on a confirming one."""
    parent = _parent(u.unit)
    why: MarkWhy = "gone" if err.status == 404 else "no_access"
    await u.observe(parent, why, err.evidence)
    if err.evidence == FACTS:
        u.note(f"no permission to read the history of {parent}")
    else:
        u.note("gone" if why == "gone" else f"unreadable {parent}: {err.status}")
    return "lost"
