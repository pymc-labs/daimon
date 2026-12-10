"""A workspace with a source to copy, a provider in memory, and workers over the real store.

Every time a test needs is short or injected: the schedule's clock is `Clock`, a run's budget
is given per worker, and a run is held or killed at a pause point (`Hold`), so no test waits
out a lease, a deadline or a wait.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta

from daimon.core.audience import scope
from daimon.core.config import Settings
from daimon.core.directory import NO_DAY, MarkKind
from daimon.core.ids import RoomKey, SourceId, TenantId
from daimon.data.copy import Debts, PausePoint, RunEnd, Store, Worker, debts
from daimon.data.marks import MarkIn, write_marks
from daimon.data.store import StoredRecord, stored_records
from daimon.testing.copy_runner import runner_for
from daimon.testing.copy_world import GUILD, Provider
from daimon.testing.data_world import add_workspace, main_publishes
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

_DB = {"database": {"url": "postgresql+asyncpg://u:p@localhost/d"}}
_STORE = {"data_store": {"url": "postgresql+asyncpg://data:p@localhost/d"}}
#: A deployment with a data store and Server history set nowhere: each workspace's own row decides.
SETTINGS = Settings.model_validate(_DB | _STORE)
_HELD = (
    "SELECT r.payload->>'room', c.day FROM data.review_candidates c "
    "JOIN data.records r ON r.id = c.record_id WHERE c.source_id = :s"
)
_HELD_IDS = "SELECT record_id FROM data.review_candidates WHERE source_id = :s"


async def shown_records(
    conn: AsyncConnection, tenant: TenantId, source: SourceId
) -> list[StoredRecord]:
    """Every record the source stores but those held for review, in the caller's
    transaction."""
    rows = await stored_records(conn, tenant, source)
    held = set((await conn.execute(text(_HELD_IDS), {"s": source})).scalars())
    return [r for r in rows if r.id not in held]


#: A made-up bot token: no request leaves the process.
TOKEN = SecretStr("not-a-real-token")


@dataclass
class Clock:
    """The schedule's clock, moved by the test."""

    at: datetime = field(default_factory=lambda: datetime.now(UTC))

    def now(self) -> datetime:
        return self.at

    def advance(self, by: timedelta) -> None:
        self.at += by


class Killed(Exception):
    """A run killed at a pause point: nothing after it runs, the lease is left to lapse."""


@dataclass
class Hold:
    """At the `nth` time a run reaches `point`: kill it, or hold it until `release`."""

    point: PausePoint
    nth: int = 1
    kill: bool = False
    seen: int = 0
    reached: asyncio.Event = field(default_factory=asyncio.Event)
    go: asyncio.Event = field(default_factory=asyncio.Event)

    async def __call__(self, point: PausePoint, info: Mapping[str, object]) -> None:
        del info
        if point != self.point:
            return
        self.seen += 1
        if self.seen != self.nth:
            return
        if self.kill:
            raise Killed(point)
        self.reached.set()
        await self.go.wait()

    async def arrived(
        self, run: asyncio.Task[RunEnd | str] | None = None, seconds: float = 10
    ) -> bool:
        """Wait until a run is held here: True; False when `run` ended first. A run that does
        neither within `seconds` fails the test."""
        reached = asyncio.create_task(self._reached())
        waits = [reached] if run is None else [reached, run]
        done, _ = await asyncio.wait(waits, timeout=seconds, return_when=asyncio.FIRST_COMPLETED)
        reached.cancel()
        if not done:
            raise AssertionError(f"no run reached {self.point} within {seconds} s")
        return self.reached.is_set()

    async def _reached(self) -> None:
        await self.reached.wait()

    def release(self) -> None:
        self.go.set()


@dataclass
class CopyEnv:
    """One workspace with Server history on and one started source of kind `discord`."""

    app: AsyncEngine
    owner: AsyncEngine
    tenant: TenantId
    source: SourceId
    world: Provider = field(default_factory=Provider)
    clock: Clock = field(default_factory=Clock)
    store_type: type[Store] = Store
    """The store every worker of this source uses: a test's unsafe variant replaces it."""

    def store(self, *, now: bool = True) -> Store:
        return self.store_type(self.app, SETTINGS, now=self.clock.now if now else None)

    def worker(
        self, name: str = "w1", *, budget: float = 600.0, hold: Hold | None = None
    ) -> Worker:
        worker = Worker(self.store(), TOKEN, name, budget_seconds=budget, idle=0.0)
        worker.runners = runner_for(self.world)
        if hold is not None:
            worker.pause = hold
        return worker

    async def once(
        self, name: str = "w1", *, budget: float = 600.0, hold: Hold | None = None
    ) -> RunEnd | str:
        """`Worker.once` for this source alone: other tests' sources share the database."""
        worker = self.worker(name, budget=budget, hold=hold)
        if (self.tenant, self.source) not in await worker.store.due():
            return "idle"
        lease = await worker.store.take(self.tenant, self.source, worker.name)
        return "idle" if lease is None else await worker.run(lease)

    async def settle(self, *, budget: float = 600.0, limit: int = 60) -> list[RunEnd | str]:
        """Run until nothing is due, each run's continuation made due at once."""
        ends: list[RunEnd | str] = []
        for _ in range(limit):
            await self.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
            end = await self.once(budget=budget)
            ends.append(end)
            if end == "idle":
                return ends
        raise AssertionError(f"still due after {limit} runs: {ends[-5:]}")

    async def sql(self, statement: str, **params: object) -> None:
        """A statement in the source's workspace, as the store's login."""
        async with self.app.begin() as conn:
            await scope(conn, self.tenant)
            await conn.execute(text(statement), {"s": self.source, "t": self.tenant, **params})

    async def value(self, statement: str, **params: object) -> object:
        async with self.app.begin() as conn:
            await scope(conn, self.tenant)
            got = await conn.execute(text(statement), {"s": self.source, **params})
            return got.scalar()

    async def expire(self) -> None:
        """The lease lapses, as it does when its worker dies."""
        await self.sql(
            "UPDATE data.source_work SET lease_until = now() - interval '1 second' "
            "WHERE source_id = :s"
        )

    async def feature(self, value: str | None) -> None:
        """Server history's workspace row: `on`, `off`, or none."""
        async with self.owner.begin() as conn:
            await conn.execute(
                text("DELETE FROM feature_values WHERE tenant_id = :t AND key = 'server_history'"),
                {"t": self.tenant},
            )
            if value is not None:
                await conn.execute(
                    text(
                        "INSERT INTO feature_values (tenant_id, tier, key, value, locked, surface) "
                        "VALUES (:t, 'workspace', 'server_history', :v, false, 'cli')"
                    ),
                    {"t": self.tenant, "v": value},
                )

    async def mark(self, kind: MarkKind, channel: str, day: date = NO_DAY) -> int:
        """A change Discord announced, written by the chat process's own writer: on every
        source of the workspace that copies the server. The rows written."""
        return await write_marks(
            self.app, self.tenant, GUILD, [MarkIn(channel, kind, day)], SETTINGS
        )

    async def stored(self) -> dict[tuple[RoomKey, date], list[str]]:
        """Every day the store holds for the source but those held for review (`held`), by
        room and day."""
        async with self.app.begin() as conn:
            rows = await shown_records(conn, self.tenant, self.source)
        return {
            (RoomKey(str(r.payload["room"])), date.fromisoformat(str(r.payload["day"]))): list(
                r.body
            )
            for r in rows
        }

    async def held(self) -> set[tuple[RoomKey, date]]:
        """The stored days held for review: hidden, and kept until the delete limit or an
        operator lets them go."""
        async with self.app.begin() as conn:
            await scope(conn, self.tenant)
            got = await conn.execute(text(_HELD), {"s": self.source})
            return {(RoomKey(room), day) for room, day in got.tuples()}

    async def debts(self) -> Debts:
        async with self.app.begin() as conn:
            await scope(conn, self.tenant)
            return await debts(conn, self.source, now=self.clock.now())

    async def lease_epoch(self) -> int:
        got = await self.value("SELECT lease_epoch FROM data.source_work WHERE source_id = :s")
        assert isinstance(got, int)
        return got


async def add_copy_source(
    app: AsyncEngine,
    tenant: TenantId,
    *,
    publication: str = "started",
    excluded: tuple[str, ...] = (),
) -> SourceId:
    """A Discord source of the workspace with its work row: a first copy is owed."""
    source = SourceId(uuid.uuid4())
    async with app.begin() as conn:
        await scope(conn, tenant)
        await conn.execute(
            text(
                "INSERT INTO data.sources (id, tenant_id, kind, connection, publication, excluded) "
                "VALUES (:i, :t, 'discord', :c, :p, :x)"
            ),
            {"i": source, "t": tenant, "c": GUILD, "p": publication, "x": list(excluded)},
        )
        await conn.execute(
            text("INSERT INTO data.source_work (source_id, tenant_id) VALUES (:i, :t)"),
            {"i": source, "t": tenant},
        )
    return source


async def make_copy_env(
    app: AsyncEngine, owner: AsyncEngine, *, demo_chat: str | None = "on"
) -> CopyEnv:
    tenant = await add_workspace(owner)
    env = CopyEnv(app, owner, tenant, await add_copy_source(app, tenant))
    await env.feature(demo_chat)
    await main_publishes(app, owner, tenant)
    return env
