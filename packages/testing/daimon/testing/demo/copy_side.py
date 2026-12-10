"""The copy's side of a booted demo, as the proof's driver reaches it: the stand-in Discord
server's controls, the copy worker killed, started and waited for, and what the chat process
does for the copy.

The booted proof has no running bot. Main's read of the server and the copy's directory
(`AudienceSync` with `StoreDirectory`, over main's REST reader) and the chat process's mark
writer (`DataChanges`) run here, in the driver's process, against the stand-in through the
launcher's transport and its made-up credential. A running bot is the preview matrix's job.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncGenerator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Literal, Protocol
from unittest.mock import MagicMock

import discord
import httpx
from daimon.adapters.discord.audience_directory import MainPublication
from daimon.adapters.discord.audience_rest import DiscordRestReader
from daimon.adapters.discord.audience_sync import AudienceSync
from daimon.adapters.discord.data_changes import (
    DATA_EVENTS,
    SESSION_EVENTS,
    DataChanges,
    MarksConfig,
    Parser,
    Payload,
    store_writer,
    watch_data_changes,
)
from daimon.adapters.discord.directory_store import StoreDirectory, StoreWriter
from daimon.core.audience import scope
from daimon.core.data_store.query import first_row
from daimon.core.db import build_engine, build_session_factory
from daimon.core.directory import Outcome
from daimon.core.errors import DaimonError
from daimon.core.ids import SourceId, TenantId
from daimon.core.ma_identity import discord_workspace
from daimon.core.platform_groups import DISCORD_API
from daimon.data.copy import NEW_EVERY
from daimon.data.sources.status import find_source
from daimon.testing.copy_env import shown_records
from daimon.testing.discord_standin import BOT
from daimon.testing.discord_standin.app import ControlOut
from daimon.testing.discord_standin.launcher import STANDIN_TOKEN, ToStandIn, standin_settings
from pydantic import BaseModel, JsonValue, SecretStr, TypeAdapter
from sqlalchemy import (
    BigInteger,
    Boolean,
    Text,
    literal,
    literal_column,
    select,
    text,
    union_all,
)
from sqlalchemy.ext.asyncio import AsyncEngine

__all__ = ["ComposeWorker", "CopySide", "CopySideFailed", "WorkerControl", "open_copy_side"]

#: How long the worker may take to finish what is due, or the stand-in to see a held request.
WAIT_S = 120.0
#: Work due this soon is still the worker's: a wait for Discord's limit, not an end.
SOON = timedelta(seconds=30)
_POLL_S = 0.2
_HELD = "EXISTS (SELECT 1 FROM data.source_work WHERE source_id = :s AND lease_until > now())"
#: Leased, or due by `:soon`, read in one statement: one snapshot, so a lease taken between
#: two reads cannot look like an idle copy.
_BUSY = (
    f"SELECT {_HELD} OR EXISTS (SELECT 1 FROM "
    "data.due_sources(CAST(:soon AS timestamptz)) d WHERE d.source_id = :s)"
)
#: The deadlines fifteen minutes passing (`NEW_EVERY`) reaches, as the product wrote them
#: (`_Deadlines`). The worker's clock is the database's.
_DEADLINES = (
    "SELECT new_due_at, continue_at, now() AS now FROM data.source_work WHERE source_id = :s"
)
_AGE = (
    "UPDATE data.source_work SET new_due_at = new_due_at - CAST(:by AS interval), "
    "continue_at = continue_at - CAST(:by AS interval) WHERE source_id = :s"
)
_COUNT = literal_column("count(*)", BigInteger)
_DAYS = (
    select(literal_column("payload->>'channel'", Text), _COUNT)
    .select_from(text("data.records"))
    .where(text("tenant_id = :t"))
    .group_by(text("1"))
)
#: A room's id in its key: a channel's, or a thread's after its channel's.
_ROOM_ID = "substring(room_key from '[^:/]+$')"
_COPIED = (
    select(literal_column(_ROOM_ID, Text), literal_column("state = 'scanned'", Boolean))
    .select_from(text("data.copy_positions"))
    .where(text("tenant_id = :t"))
)
#: Each stored day of some channels and threads (`:rooms`), by room: how many, a digest of their
#: bodies, how many chunks, and a digest of the chunks' text, each in the days' order.
_ROOM_DAYS = (
    select(
        literal_column("r.payload->>'channel'", Text),
        _COUNT,
        literal_column("md5(string_agg(CAST(r.body AS text), '|' ORDER BY r.occurred_at))", Text),
        literal_column("CAST(sum(c.n) AS bigint)", BigInteger),
        literal_column("md5(string_agg(c.texts, '|' ORDER BY r.occurred_at))", Text),
    )
    .select_from(
        text(
            "data.records r CROSS JOIN LATERAL (SELECT count(*) AS n, "
            "coalesce(string_agg(k.text, '|' ORDER BY k.ord), '') AS texts "
            "FROM data.chunks k WHERE k.record_id = r.id) c"
        )
    )
    .where(text("r.tenant_id = :t AND r.payload->>'channel' = ANY(CAST(:rooms AS text[]))"))
    .group_by(text("1"))
)
#: Every table of a copy, each with the workspace's rows: a footprint is each one's count and
#: a digest of its rows, so any write shows.
_TABLES = (
    "sources",
    "source_work",
    "copy_positions",
    "day_marks",
    "parent_listings",
    "pending_threads",
    "records",
    "chunks",
)
_FOOTPRINT = union_all(
    *(
        select(
            literal(table, Text),
            _COUNT,
            literal_column(
                "md5(coalesce(string_agg(CAST(t AS text), '|' ORDER BY CAST(t AS text)), ''))",
                Text,
            ),
        )
        .select_from(text(f"data.{table} t"))
        .where(text("t.tenant_id = :t"))
        for table in _TABLES
    )
)
_EXPECTED: TypeAdapter[dict[str, str]] = TypeAdapter(dict[str, str])

type Footprint = dict[str, tuple[int, str]]
"""Each table's rows of a workspace, or each part of some rooms' stored days: how many, and a
digest of them."""


def _rooms(days: list[str]) -> list[str]:
    """The rooms of ``room@day`` keys, each once: a mismatch's size without its words."""
    return sorted({day.partition("@")[0] for day in days})


class _Deadlines(BaseModel):
    """The next pass for new messages, when a held run continues (None: none is held), and
    the database's clock."""

    new_due_at: datetime | None
    continue_at: datetime | None
    now: datetime


def _within(now: datetime, what: str, at: datetime | None) -> None:
    """``at`` is set and no more than `NEW_EVERY` after ``now``. One already past is fine: a
    slow machine reaches this check after a deadline the product set correctly."""
    if at is None or at > now + NEW_EVERY:
        raise CopySideFailed(f"{what} is at {at}, not within {NEW_EVERY} after {now}")


class CopySideFailed(DaimonError, AssertionError):
    """The copy's side did not do what a step asked: the worker never went idle, the store
    differs from the stand-in, or a mark was left unwritten."""

    code: Literal["demo_copy_side_failed"] = "demo_copy_side_failed"


class WorkerControl(Protocol):
    """How the driver kills and starts the copy worker."""

    async def kill(self) -> None: ...

    async def start(self) -> None: ...


@dataclass(frozen=True, slots=True)
class ComposeWorker:
    """The `data-worker` service of a Compose file, killed and started with `docker compose`."""

    file: str
    service: str = "data-worker"

    async def kill(self) -> None:
        await self._compose("kill", self.service)

    async def start(self) -> None:
        # Not `start`, which starts the services it depends on too, and so seeds again.
        await self._compose("up", "-d", "--no-deps", self.service)

    async def _compose(self, *args: str) -> None:
        command = ("docker", "compose", "-f", self.file, "--profile", "data-worker", *args)
        done = await asyncio.create_subprocess_exec(*command)
        if await done.wait() != 0:
            raise CopySideFailed(f"{' '.join(command)} exited {done.returncode}")


@dataclass
class _Gate:
    """The directory's writer, with its writes held while the gate is shut."""

    inner: StoreWriter
    open: asyncio.Event = field(default_factory=asyncio.Event)

    async def copies(self, tenant_id: TenantId) -> bool:
        return await self.inner.copies(tenant_id)

    async def write(self, publication: MainPublication) -> Outcome:
        await self.open.wait()
        return await self.inner.write(publication)


def _cached_server(guild: int) -> MagicMock:
    """What main's read takes of discord.py's cached server, and no more: its id, that it is
    available, and the bot's own member. The proof has no gateway to fill a cache from."""
    server = MagicMock(spec=discord.Guild)
    server.id, server.unavailable, server.me = guild, False, discord.Object(id=int(BOT))
    return server


def _ignore(data: Payload) -> None:
    del data


@dataclass
class CopySide:
    """The copy of one server (`guild`) in a booted stack. Open it with `open_copy_side`."""

    guild: str
    standin_url: str
    worker: WorkerControl
    store: AsyncEngine
    sync: AudienceSync
    server: discord.Guild
    """What main's read takes of discord.py's cached server (`_cached_server`)."""
    directory: StoreDirectory
    gate: _Gate
    http: httpx.AsyncClient
    """Plain HTTP, for the stand-in's ``/control``."""
    discord: httpx.AsyncClient
    """Discord's address, sent to the stand-in with the launcher's made-up credential."""
    renewal: asyncio.Task[None] | None = None
    kept: dict[str, Footprint] = field(default_factory=dict[str, Footprint])
    """Footprints kept by name (`keep`)."""

    @property
    def tenant(self) -> TenantId:
        return discord_workspace(self.guild)

    # --- the stand-in -------------------------------------------------------------------

    async def control(self, body: JsonValue) -> str:
        """POST ``body`` to the stand-in's ``/control``; its answer, as JSON text."""
        got = await self.http.post(f"{self.standin_url}/control", json=body)
        got.raise_for_status()
        return got.text

    # --- the worker ---------------------------------------------------------------------

    async def kill(self) -> None:
        await self.worker.kill()

    async def start(self) -> None:
        await self.worker.start()

    async def wait_idle(self) -> None:
        """Until nothing of the copy is due or leased, nor due within `SOON` (a run that gave
        its lease back to wait out Discord's limit is not done): a killed worker's lease lapses
        first."""

        async def idle() -> bool:
            return not await self._busy()

        await self._until(idle, "the worker still had work after the wait")

    async def matches(self) -> None:
        """The store holds exactly what the stand-in shows the bot, day by day, but the days
        held for review, which stay stored after Discord stops showing them."""
        stored = await self._stored()
        expected = _EXPECTED.validate_python(
            json.loads(await self.control({"expected": True}))["expected"]
        )
        if stored != expected:
            extra = sorted(stored.keys() - expected.keys())
            missing = sorted(expected.keys() - stored.keys())
            differ = sorted(k for k in stored.keys() & expected.keys() if stored[k] != expected[k])
            raise CopySideFailed(
                f"the store differs from the stand-in: {len(extra)} days too many "
                f"{_rooms(extra)}, {len(missing)} missing {_rooms(missing)}, "
                f"{len(differ)} differ {_rooms(differ)}"
            )

    async def due(self, *, continuing: bool) -> None:
        """Fifteen minutes on (`NEW_EVERY`). First the deadlines the product wrote: the next
        pass for new messages, and, when ``continuing``, a held run's continuation, each
        within that time; with no run held, no continuation. Then each moves that much
        earlier, and the product's own rules decide what is due."""
        source = await self._source()
        if source is None:
            raise CopySideFailed(f"server {self.guild} has no copy")
        async with self.store.begin() as conn:
            await scope(conn, self.tenant)
            at = await first_row(conn, _Deadlines, _DEADLINES, {"s": source})
            if at is None:
                raise CopySideFailed(f"server {self.guild}'s copy has no work row")
            _within(at.now, "the next pass for new messages", at.new_due_at)
            if continuing:
                _within(at.now, "the held run's continuation", at.continue_at)
            elif at.continue_at is not None:
                raise CopySideFailed(f"no run is held, yet the copy continues at {at.continue_at}")
            _ = await conn.execute(text(_AGE), {"s": source, "by": NEW_EVERY})

    async def copied(self, guild: str) -> dict[str, bool]:
        """Whether each room's own copy has ended (its position is `scanned`), by its id."""
        tenant = discord_workspace(guild)
        async with self.store.begin() as conn:
            await scope(conn, tenant)
            rows = await conn.execute(_COPIED, {"t": tenant})
            return {str(room): ended for room, ended in rows.tuples()}

    async def waiting(self, channel: str) -> None:
        """Until a request of ``channel`` waits on the stand-in's hold."""

        async def held() -> bool:
            return channel in ControlOut.model_validate_json(await self.control({})).waiting

        await self._until(held, f"no request of channel {channel} reached the stand-in's hold")

    async def days(self, guild: str) -> dict[str, int]:
        """How many days the store holds of each channel or thread of ``guild``, by its id."""
        tenant = discord_workspace(guild)
        async with self.store.begin() as conn:
            await scope(conn, tenant)
            rows = await conn.execute(_DAYS, {"t": tenant})
            return {str(channel): days for channel, days in rows.tuples()}

    async def keep(self, guild: str, name: str, rooms: Sequence[str]) -> None:
        self.kept[name] = await self._footprint(guild, rooms)

    async def same_as(self, guild: str, name: str, rooms: Sequence[str]) -> None:
        """The workspace of ``guild`` holds what it held when its footprint was kept as
        ``name``: no row written, changed or removed; with ``rooms``, no stored day of those
        channels or threads, nor its chunks."""
        before, now = self.kept[name], await self._footprint(guild, rooms)
        if now != before:
            changed = {
                part: (before.get(part, (0, ""))[0], now.get(part, (0, ""))[0])
                for part in sorted(before.keys() | now.keys())
                if before.get(part) != now.get(part)
            }
            raise CopySideFailed(f"server {guild}'s rows changed since {name!r}: {changed}")

    async def _footprint(self, guild: str, rooms: Sequence[str]) -> Footprint:
        """Every table's rows of the workspace; with ``rooms``, those rooms' days (each
        room's ``days``: how many, and a digest of their bodies) and their ``chunks``."""
        tenant = discord_workspace(guild)
        async with self.store.begin() as conn:
            await scope(conn, tenant)
            if not rooms:
                rows = await conn.execute(_FOOTPRINT, {"t": tenant})
                return {table: (n, digest) for table, n, digest in rows.tuples()}
            found = await conn.execute(_ROOM_DAYS, {"t": tenant, "rooms": list(rooms)})
            out: Footprint = {}
            for room, days, bodies, chunks, chunk_text in found.tuples():
                out[f"{room} days"] = (days, bodies)
                out[f"{room} chunks"] = (chunks, chunk_text)
            return out

    async def _until(self, done: _Check, why: str) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + WAIT_S
        while not await done():
            if loop.time() > deadline:
                raise CopySideFailed(why)
            await asyncio.sleep(_POLL_S)

    async def _source(self) -> SourceId | None:
        found = await find_source(self.store, self.tenant, self.guild)
        return None if found is None else found.id

    async def _busy(self) -> bool:
        return await self._ask(_BUSY, {"soon": datetime.now(UTC) + SOON})

    async def _ask(self, sql: str, args: Mapping[str, object]) -> bool:
        source = await self._source()
        if source is None:
            raise CopySideFailed(f"server {self.guild} has no copy")
        async with self.store.begin() as conn:
            await scope(conn, self.tenant)
            return (await conn.execute(text(sql), {**args, "s": source})).scalar() is True

    async def _stored(self) -> dict[str, str]:
        source = await self._source()
        if source is None:
            return {}
        async with self.store.begin() as conn:
            rows = await shown_records(conn, self.tenant, source)
        return {f"{r.payload['room']}@{r.payload['day']}": "".join(r.body) for r in rows}

    # --- main's read and the directory, as the chat process keeps them -------------------

    async def reconcile(self, *, held: bool) -> None:
        """Main reads the server and publishes its room facts; the directory is written from
        that read, unless its writes are held."""
        self._hold(held)
        if self.renewal is None:
            # The bot's maintenance loop: renews main's facts and starts what failed again.
            self.renewal = asyncio.create_task(self.sync.run(lambda: [self.server]))
        await self.sync.tick([self.server])
        await self.sync.reconcile(self.server)
        await self._settle(held=held)

    async def change(self, member: str, *, held: bool) -> None:
        """The gateway reports ``member`` (a Discord user id) as the stand-in has them now;
        main folds the change in place and reads the server again."""
        self._hold(held)
        path = f"{DISCORD_API}/guilds/{self.guild}/members/{member}"
        got = await self.discord.get(path, headers={"Authorization": f"Bot {STANDIN_TOKEN}"})
        got.raise_for_status()
        data = {**got.json(), "guild_id": self.guild}
        self.sync.gateway_event("GUILD_MEMBER_UPDATE", int(self.guild), data, self.server)
        await self._settle(held=held)

    def _hold(self, held: bool) -> None:
        if held:
            self.gate.open.clear()
        else:
            self.gate.open.set()

    async def _settle(self, *, held: bool) -> None:
        """Main's reads and writes are done; unless held, so are the directory's, including a
        publish it asked main for again."""
        for _ in range(2):
            await self.sync.settle()
            if not held:
                await self.directory.drain()

    # --- the chat process's mark writer --------------------------------------------------

    async def gateway(
        self, event: str, payloads: Sequence[Mapping[str, JsonValue]], limit: int | None
    ) -> None:
        """Deliver ``payloads`` as gateway events of the server to a mark writer bounded by
        ``limit``, and close it: the step ends once every mark is written."""
        settings = standin_settings(str(self.store.url))
        config = MarksConfig() if limit is None else MarksConfig(limit=limit)
        changes = DataChanges(
            store_writer(self.store, settings, lock_wait_ms=config.lock_wait_ms), config=config
        )
        parsers: dict[str, Parser] = dict.fromkeys((*DATA_EVENTS, *SESSION_EVENTS), _ignore)
        watch_data_changes(parsers, changes)
        for payload in payloads:
            parsers[event]({**payload, "guild_id": self.guild})
        if (left := await changes.close()) != 0:
            raise CopySideFailed(f"{left} marks were not written")


class _Check(Protocol):
    async def __call__(self) -> bool: ...


@contextlib.asynccontextmanager
async def open_copy_side(
    *, guild: str, main_url: str, store_url: str, standin_url: str, worker: WorkerControl
) -> AsyncGenerator[CopySide]:
    """The copy's side of a stack: main's database as its owner (`main_url`), the store as
    its login (`store_url`), the stand-in, and the worker's control."""
    main = build_engine(main_url, pool_size=2, max_overflow=2)
    store = build_engine(store_url, pool_size=4, max_overflow=0)
    settings = standin_settings(store_url)
    sessions = build_session_factory(main)
    gate = _Gate(StoreWriter(store, sessions, settings))
    gate.open.set()
    directory = StoreDirectory(gate)
    reader = DiscordRestReader(SecretStr(STANDIN_TOKEN), transport=ToStandIn(standin_url))
    sync = AudienceSync(sessions, reader=reader, directory=directory, debounce_s=0.0)
    side: CopySide | None = None
    try:
        async with (
            httpx.AsyncClient(timeout=30) as http,
            httpx.AsyncClient(transport=ToStandIn(standin_url), timeout=30) as to_discord,
        ):
            server = _cached_server(int(guild))
            side = CopySide(
                guild, standin_url, worker, store, sync, server, directory, gate, http, to_discord
            )
            yield side
    finally:
        if side is not None and side.renewal is not None:
            side.renewal.cancel()
            await asyncio.gather(side.renewal, return_exceptions=True)
        gate.open.set()
        await sync.settle()
        await directory.drain()
        await store.dispose()
        await main.dispose()
