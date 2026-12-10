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
from daimon.core.db import build_engine, build_session_factory
from daimon.core.directory import Outcome
from daimon.core.errors import DaimonError
from daimon.core.ids import SourceId, TenantId
from daimon.core.ma_identity import discord_workspace
from daimon.core.platform_groups import DISCORD_API
from daimon.data.sources.status import find_source
from daimon.data.store import stored_records
from daimon.testing.discord_standin import BOT
from daimon.testing.discord_standin.launcher import STANDIN_TOKEN, ToStandIn, standin_settings
from pydantic import JsonValue, SecretStr, TypeAdapter
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

__all__ = ["ComposeWorker", "CopySide", "CopySideFailed", "WorkerControl", "open_copy_side"]

#: How long the worker may take to finish what is due, or to take the copy's lease.
WAIT_S = 120.0
#: Work due this soon is still the worker's: a wait for Discord's limit, not an end.
SOON = timedelta(seconds=30)
_POLL_S = 0.2
_HELD = "EXISTS (SELECT 1 FROM data.source_work WHERE source_id = :s AND lease_until > now())"
_LEASED = f"SELECT {_HELD}"
#: Leased, or due by `:soon`, read in one statement: one snapshot, so a lease taken between
#: two reads cannot look like an idle copy.
_BUSY = (
    f"SELECT {_HELD} OR EXISTS (SELECT 1 FROM "
    "data.due_sources(CAST(:soon AS timestamptz)) d WHERE d.source_id = :s)"
)
_EXPECTED: TypeAdapter[dict[str, str]] = TypeAdapter(dict[str, str])


def _rooms(days: list[str]) -> list[str]:
    """The rooms of ``room@day`` keys, each once: a mismatch's size without its words."""
    return sorted({day.partition("@")[0] for day in days})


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

    async def kill(self, *, mid_run: bool) -> None:
        """Kill the worker; with ``mid_run``, once it holds the copy's lease."""
        if mid_run:
            await self._until(self._leased, "the worker never took the copy's lease")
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
        """The store holds exactly what the stand-in shows the bot, day by day."""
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

    async def _leased(self) -> bool:
        return await self._ask(_LEASED, {})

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
            rows = await stored_records(conn, self.tenant, source)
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
