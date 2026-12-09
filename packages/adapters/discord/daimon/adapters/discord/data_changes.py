"""Discord's announcements of changed history, turned into marks for the data copy.

`watch_data_changes` wraps discord.py's raw parsers for `DATA_EVENTS` and `SESSION_EVENTS`,
like `watch_gateway`: before discord.py's cache and before any handler, so none of chat's own
early returns hides a change and none of chat's handlers changes. The wrapper only records:
`DataChanges.observe` adds the event's marks (`marks_of`) to its server's waiting keys, with
no await and no I/O, and starts that server's writer.

Each server has its own writer task, its waiting keys, the keys being written and its count
of failed writes: retry state is per server. The servers share the data store's pool (2 plus 2
connections), its database and the event loop, so a busy pool delays a server's write; the
wait for a connection counts in the write's `write_timeout_s`, after which the write has
failed. A server's writer waits `wait_s` after its first key, then writes everything waiting
in one transaction (`daimon.data.marks.write_marks`). A failed write is merged back with the
newer keys and tried again after a wait that doubles per failure in a row up to
`backoff_cap_s`, and is `wait_s` again after a success. An error outside the write is logged
(`discord.marks.run_failed`), counted as a failure, and the writer goes on after that same
backoff, timed by the event loop itself in case the error was the writer's wait. A write that
failed after its commit is written again, which only gives its marks a newer number.

Memory: per server, at most `limit` day keys, waiting and being written together; past it the
waiting day keys collapse to one whole-room key per room (`room_delete` if any was a delete,
else `room_edit`). Whole-room and deleted-thread keys are not capped: one per room or thread
that changed while the store failed.

`close` is the writer's one shutdown, reached from every exit path once the gateway has
closed: it takes no more keys, lets each write in flight finish, then writes what waits until
nothing is held or `close_s` has passed; a writer cancelled then gets one `write_timeout_s` to
roll back. It logs `discord.marks.closed` or `discord.marks.unflushed`. Cancelling its caller
does not cut it short. A process killed before that loses what it held.

Not marks: every other gateway event (`NOT_MARKS`, with why). An access change is main's and
the directory's (their invalidation and freshness check), not a content mark. The session
events write nothing either: a new session or a server back from an outage may have missed
events Discord will not send again, which is logged as `discord.marks.possible_gap`; a resumed
session missed nothing, since Discord sends the missed events again.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, MutableMapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from typing import Final

import structlog
from daimon.core.config import Settings
from daimon.core.directory import MarkKind
from daimon.core.ma_identity import discord_workspace
from daimon.data.marks import MARK_LOCK_WAIT_MS, MarkIn, day_of, write_marks
from pydantic import TypeAdapter
from sqlalchemy.ext.asyncio import AsyncEngine

log = structlog.get_logger(__name__)

#: The gateway events that write a mark (`marks_of`).
DATA_EVENTS: Final = (
    "MESSAGE_UPDATE",
    "MESSAGE_DELETE",
    "MESSAGE_DELETE_BULK",
    "THREAD_DELETE",
    "CHANNEL_DELETE",
)
#: The gateway events that start a session or end a server's outage: no mark, a gap logged.
SESSION_EVENTS: Final = ("READY", "RESUMED", "GUILD_CREATE", "GUILD_DELETE")
#: Every other gateway event, by why it writes no mark. Names, not patterns: a gateway event
#: discord.py adds fails `test_every_gateway_event_and_lifecycle_handler_is_decided` until
#: someone decides it.
NOT_MARKS: Final[Mapping[str, frozenset[str]]] = {
    "a new message is read by the copy's pass for new messages": frozenset({"MESSAGE_CREATE"}),
    "it changes who may read a room, not what the copy holds: main's invalidation and the "
    "directory's freshness check": frozenset(
        [
            "GUILD_UPDATE",
            "GUILD_MEMBER_ADD",
            "GUILD_MEMBER_UPDATE",
            "GUILD_MEMBER_REMOVE",
            "GUILD_MEMBERS_CHUNK",
            "GUILD_ROLE_CREATE",
            "GUILD_ROLE_UPDATE",
            "GUILD_ROLE_DELETE",
            "GUILD_BAN_ADD",
            "GUILD_BAN_REMOVE",
            "CHANNEL_CREATE",
            "CHANNEL_UPDATE",
            "THREAD_MEMBER_UPDATE",
            "THREAD_MEMBERS_UPDATE",
            "APPLICATION_COMMAND_PERMISSIONS_UPDATE",
        ]
    ),
    "a new, renamed or archived thread is found by the copy's listings and inventory": frozenset(
        {"THREAD_CREATE", "THREAD_UPDATE", "THREAD_LIST_SYNC"}
    ),
    "the copy keeps no reactions, pins, polls or typing": frozenset(
        [
            "MESSAGE_REACTION_ADD",
            "MESSAGE_REACTION_REMOVE",
            "MESSAGE_REACTION_REMOVE_ALL",
            "MESSAGE_REACTION_REMOVE_EMOJI",
            "MESSAGE_POLL_VOTE_ADD",
            "MESSAGE_POLL_VOTE_REMOVE",
            "CHANNEL_PINS_UPDATE",
            "TYPING_START",
        ]
    ),
    "it is not a room's history": frozenset(
        [
            "AUTO_MODERATION_ACTION_EXECUTION",
            "AUTO_MODERATION_RULE_CREATE",
            "AUTO_MODERATION_RULE_DELETE",
            "AUTO_MODERATION_RULE_UPDATE",
            "ENTITLEMENT_CREATE",
            "ENTITLEMENT_DELETE",
            "ENTITLEMENT_UPDATE",
            "GUILD_AUDIT_LOG_ENTRY_CREATE",
            "GUILD_EMOJIS_UPDATE",
            "GUILD_INTEGRATIONS_UPDATE",
            "GUILD_SCHEDULED_EVENT_CREATE",
            "GUILD_SCHEDULED_EVENT_DELETE",
            "GUILD_SCHEDULED_EVENT_UPDATE",
            "GUILD_SCHEDULED_EVENT_USER_ADD",
            "GUILD_SCHEDULED_EVENT_USER_REMOVE",
            "GUILD_SOUNDBOARD_SOUNDS_UPDATE",
            "GUILD_SOUNDBOARD_SOUND_CREATE",
            "GUILD_SOUNDBOARD_SOUND_DELETE",
            "GUILD_SOUNDBOARD_SOUND_UPDATE",
            "GUILD_STICKERS_UPDATE",
            "INTEGRATION_CREATE",
            "INTEGRATION_DELETE",
            "INTEGRATION_UPDATE",
            "INTERACTION_CREATE",
            "INVITE_CREATE",
            "INVITE_DELETE",
            "PRESENCE_UPDATE",
            "STAGE_INSTANCE_CREATE",
            "STAGE_INSTANCE_DELETE",
            "STAGE_INSTANCE_UPDATE",
            "SUBSCRIPTION_CREATE",
            "SUBSCRIPTION_DELETE",
            "SUBSCRIPTION_UPDATE",
            "USER_UPDATE",
            "VOICE_CHANNEL_EFFECT_SEND",
            "VOICE_SERVER_UPDATE",
            "VOICE_STATE_UPDATE",
            "WEBHOOKS_UPDATE",
        ]
    ),
}
#: The events the adapter listens to that come from no gateway event, by what they mean for
#: marks. The test finds the listeners wherever they are registered.
CLIENT_EVENTS: Final[Mapping[str, str]] = {
    "disconnect": "no mark: a resume gets the missed events again, a fresh start logs a gap",
    "drain": "no mark: the bot's own shutdown notice to its cogs; `close` follows the gateway",
}

type Write = Callable[[int, Sequence[MarkIn]], Awaitable[int]]
"""Write one server's marks (its Discord id, the marks) in one transaction: rows written."""
type Payload = Mapping[str, object]
"""A gateway event's JSON as discord.py's parser receives it; Discord sends ids as strings."""
type Parser = Callable[[Payload], None]

_IDS: Final = TypeAdapter(list[str])


def marks_of(event: str, data: Payload) -> list[MarkIn]:
    """The marks one gateway payload asks for. An update with no `edited_timestamp` (an
    embed, a pin, a flag) changed no words. A message in a thread names the thread."""
    match event:
        case "MESSAGE_UPDATE" if data.get("edited_timestamp"):
            return [MarkIn(str(data["channel_id"]), "edit", day_of(str(data["id"])))]
        case "MESSAGE_DELETE":
            return [MarkIn(str(data["channel_id"]), "delete", day_of(str(data["id"])))]
        case "MESSAGE_DELETE_BULK":
            days = sorted({day_of(i) for i in _IDS.validate_python(data["ids"])})
            return [MarkIn(str(data["channel_id"]), "delete", d) for d in days]
        case "THREAD_DELETE" | "CHANNEL_DELETE":
            return [MarkIn(str(data["id"]), "thread_gone")]
        case _:
            return []


class Keys:
    """One server's keys: each day's `edit` or `delete` (a delete wins), each room's
    `room_edit` or `room_delete` (a delete wins; it absorbs the room's day keys, its walk reads
    every day), and each deleted thread or channel."""

    def __init__(self) -> None:
        self.days: dict[tuple[str, date], MarkKind] = {}
        self.rooms: dict[str, MarkKind] = {}
        self.gone: set[str] = set()

    def __len__(self) -> int:
        return len(self.days) + len(self.rooms) + len(self.gone)

    def add(self, mark: MarkIn) -> None:
        room = mark.channel_id
        if mark.kind == "thread_gone":
            self.gone.add(room)
            return
        deleted = mark.kind in ("delete", "room_delete") or self.rooms.get(room) == "room_delete"
        if mark.kind in ("room_edit", "room_delete"):
            for key in [k for k in self.days if k[0] == room]:
                deleted = self.days.pop(key) == "delete" or deleted
        if room in self.rooms or mark.kind in ("room_edit", "room_delete"):
            self.rooms[room] = "room_delete" if deleted else "room_edit"
            return
        key = (room, mark.day)
        self.days[key] = "delete" if deleted or self.days.get(key) == "delete" else "edit"

    def merge(self, other: Keys) -> None:
        for mark in other.marks():
            self.add(mark)

    def collapse(self) -> None:
        """Every day key becomes its room's whole-room key."""
        for (room, _), kind in self.days.items():
            if kind == "delete" or self.rooms.get(room) == "room_delete":
                self.rooms[room] = "room_delete"
            else:
                self.rooms.setdefault(room, "room_edit")
        self.days.clear()

    def marks(self) -> list[MarkIn]:
        return [
            *(MarkIn(room, kind, day) for (room, day), kind in self.days.items()),
            *(MarkIn(room, kind) for room, kind in self.rooms.items()),
            *(MarkIn(room, "thread_gone") for room in self.gone),
        ]


@dataclass(frozen=True, slots=True)
class MarksConfig:
    """The writer's bounds. Each is a delay a mark can meet before it is written: `wait_s`
    always, `lock_wait_ms` per lock while `publish` holds a work row, `write_timeout_s` for a
    write that does not finish, and up to `backoff_cap_s` between tries after failures."""

    limit: int = 10_000
    wait_s: float = 0.5
    write_timeout_s: float = 5.0
    lock_wait_ms: int = MARK_LOCK_WAIT_MS
    backoff_cap_s: float = 5.0
    close_s: float = 10.0

    def __post_init__(self) -> None:
        bounds = (self.limit, self.wait_s, self.write_timeout_s, self.lock_wait_ms)
        if min(*bounds, self.backoff_cap_s, self.close_s) <= 0:
            raise ValueError("every bound of the mark writer is positive")
        if self.lock_wait_ms / 1000 >= self.write_timeout_s:
            raise ValueError("a lock wait is shorter than the write that waits for it")


#: Past this many failures in a row the wait is `backoff_cap_s` whatever the settings.
_MAX_DOUBLINGS: Final = 30


@dataclass(eq=False)
class _Server:
    waiting: Keys = field(default_factory=Keys)
    writing: Keys | None = None
    failures: int = 0
    task: asyncio.Task[None] | None = None


class DataChanges:
    """The chat process's mark writer: one writer per server (see the module)."""

    def __init__(
        self,
        write: Write,
        *,
        config: MarksConfig | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._write = write
        self._config = config or MarksConfig()
        self._sleep = sleep
        self._servers: dict[int, _Server] = {}
        self._closing: asyncio.Task[int] | None = None
        self._sessions = 0
        self._unavailable: set[int] = set()

    def observe(self, event: str, guild_id: int, data: Payload) -> None:
        """One gateway payload of a server: its marks join the server's waiting keys. No
        await, no I/O. After `close` began nothing is taken (a gap, like a downtime)."""
        marks = marks_of(event, data)
        if not marks or self._closing is not None:
            return
        server = self._servers.setdefault(guild_id, _Server())
        for mark in marks:
            server.waiting.add(mark)
        self._bound(guild_id, server)
        if server.task is None or server.task.done():
            server.task = asyncio.get_running_loop().create_task(
                self._run(guild_id, server), name=f"discord.marks.{guild_id}"
            )

    def session(self, event: str, data: Payload) -> None:
        """A session event: a gap the writer can see is logged; nothing is written."""
        if event == "READY":
            if self._sessions:
                log.warning("discord.marks.possible_gap", cause="new_session")
            else:
                log.info("discord.marks.possible_gap", cause="process_start")
            self._sessions += 1
            self._unavailable.clear()
        elif event == "GUILD_DELETE" and data.get("unavailable"):
            self._unavailable.add(int(str(data["id"])))
        elif event == "GUILD_CREATE" and (guild := int(str(data["id"]))) in self._unavailable:
            self._unavailable.discard(guild)
            log.warning("discord.marks.possible_gap", cause="server_back", guild_id=str(guild))

    def held(self) -> int:
        """Keys not yet written, waiting or being written, across servers."""
        return sum(len(s.waiting) + len(s.writing or ()) for s in self._servers.values())

    def _bound(self, guild_id: int, server: _Server) -> None:
        days = len(server.waiting.days) + len(server.writing.days if server.writing else ())
        if days > self._config.limit:
            server.waiting.collapse()
            log.warning(
                "discord.marks.collapsed", guild_id=str(guild_id), rooms=len(server.waiting.rooms)
            )

    def _delay(self, server: _Server) -> float:
        """`wait_s`, doubled per failure in a row up to `backoff_cap_s`. The exponent is capped
        first: past 1,024 doublings the product is no float."""
        doublings = min(server.failures, _MAX_DOUBLINGS)
        return min(self._config.wait_s * 2.0**doublings, self._config.backoff_cap_s)

    async def _run(self, guild_id: int, server: _Server) -> None:
        while server.waiting and self._closing is None:
            try:
                await self._sleep(self._delay(server))
                if self._closing is not None:
                    return
                await self._attempt(guild_id, server)
            except Exception as err:  # not the write's (`_attempt` keeps those): a bug here
                if server.writing is not None:
                    server.waiting.merge(server.writing)
                    server.writing = None
                server.failures += 1
                error_type = type(err).__name__
                log.exception(
                    "discord.marks.run_failed", guild_id=str(guild_id), error_type=error_type
                )
                # The injected wait may be what broke, and it may break before it yields: the
                # loop's own clock keeps a broken writer from holding chat's event loop.
                await asyncio.sleep(self._delay(server))

    async def _attempt(self, guild_id: int, server: _Server) -> bool:
        """Write what waits, once. A failure merges it back; a cancel leaves it `writing`."""
        batch = server.writing = server.waiting
        server.waiting = Keys()
        try:
            async with asyncio.timeout(self._config.write_timeout_s):
                rows = await self._write(guild_id, batch.marks())
        except Exception as err:
            server.waiting.merge(batch)
            server.writing = None
            self._bound(guild_id, server)
            server.failures += 1
            if server.failures == 1:
                log.warning(
                    "discord.marks.write_failed",
                    guild_id=str(guild_id),
                    keys=len(server.waiting),
                    error_type=type(err).__name__,
                )
            return False
        server.writing = None
        if server.failures:
            log.info("discord.marks.recovered", guild_id=str(guild_id), failures=server.failures)
        server.failures = 0
        log.debug("discord.marks.flushed", guild_id=str(guild_id), keys=len(batch), rows=rows)
        return True

    async def close(self) -> int:
        """The one shutdown of the writer, from every exit path, once the gateway is closed
        (see the module); safe to call again. Returns the keys it could not write. Cancelling
        the caller does not cut the drain short: it is bounded, so the caller waits for it
        and is cancelled after."""
        closing = self._closing
        if closing is None:
            closing = self._closing = asyncio.create_task(self._drain(), name="discord.marks.close")
        cancelled = False
        while not closing.done():
            try:
                await asyncio.shield(closing)
            except asyncio.CancelledError:
                cancelled = True
        if cancelled:
            raise asyncio.CancelledError
        return closing.result()

    async def _drain(self) -> int:
        for server in self._servers.values():
            if server.task is not None and server.writing is None:
                server.task.cancel()  # waiting to write: nothing was taken from it
        drains = {
            asyncio.create_task(self._last(g, s), name=f"discord.marks.close.{g}")
            for g, s in self._servers.items()
        }
        if drains:
            _, late = await asyncio.wait(drains, timeout=self._config.close_s)
            if late:  # past the deadline: each batch still held is counted below
                writers = late | {
                    s.task for s in self._servers.values() if s.task and not s.task.done()
                }
                for task in writers:
                    task.cancel()
                # A cancelled write rolls back; together they get one write's time for it.
                _, running = await asyncio.wait(writers, timeout=self._config.write_timeout_s)
                if running:
                    log.warning("discord.marks.writers_still_running", writers=len(running))
        held = self.held()
        if held:
            log.warning("discord.marks.unflushed", keys=held, servers=len(self._servers))
        else:
            log.info("discord.marks.closed", servers=len(self._servers))
        return held

    async def _last(self, guild_id: int, server: _Server) -> None:
        if server.task is not None:
            await asyncio.wait([server.task])  # a write in flight decides its batch first
        while server.waiting:
            if not await self._attempt(guild_id, server):
                await self._sleep(self._config.wait_s)


def store_writer(engine: AsyncEngine, settings: Settings, *, lock_wait_ms: int) -> Write:
    """`Write` into the data store: a server's marks in the server's own workspace
    (`discord_workspace`, where `daimon sources` places its copy), by `write_marks`."""

    async def write(guild_id: int, marks: Sequence[MarkIn]) -> int:
        return await write_marks(
            engine,
            discord_workspace(guild_id),
            str(guild_id),
            marks,
            settings,
            lock_wait_ms=lock_wait_ms,
        )

    return write


def watch_data_changes(parsers: MutableMapping[str, Parser], changes: DataChanges | None) -> None:
    """Record each `DATA_EVENTS` and `SESSION_EVENTS` payload before discord.py parses it;
    with no writer (no data store) nothing is wrapped. A failure here is logged and never
    stops the parser. A payload with no server (a direct message) is no server's."""
    if changes is None:
        return
    for event in (*DATA_EVENTS, *SESSION_EVENTS):
        parse = parsers[event]

        def watched(data: Payload, *, event: str = event, parse: Parser = parse) -> None:
            try:
                if event in SESSION_EVENTS:
                    changes.session(event, data)
                elif (raw := data.get("guild_id")) is not None:
                    changes.observe(event, int(str(raw)), data)
            except Exception as err:
                log.exception(
                    "discord.marks.observe_failed",
                    gateway_event=event,
                    error_type=type(err).__name__,
                )
            parse(data)

        parsers[event] = watched
