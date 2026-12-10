"""A workspace whose Discord server is the stand-in, and workers that copy it through the real
store, `DiscordRun` and Discord's fixed address (an `httpx` transport to the stand-in).

Every time a test needs is short or injected: the schedule's clock is `Clock`, a lease lapses
by a write of its `lease_until`, and a wait on the bot's budget moves the budget's own rows
back by the wait (`budget_sleep`, as main's login, which owns them) instead of sleeping.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta

import httpx
from daimon.core.audience import scope
from daimon.core.directory import NO_DAY, MarkKind
from daimon.core.ids import SourceId, TenantId
from daimon.data.connectors.discord import DiscordRunner
from daimon.data.copy import (
    LEASE,
    Debts,
    Lease,
    ParentListing,
    Pause,
    PausePoint,
    ProviderKind,
    RunEnd,
    Runner,
    Store,
    Worker,
    debts,
    no_pause,
)
from daimon.data.marks import MarkIn, write_marks
from daimon.data.store import use_role_prefix
from daimon.testing.copy_env import SETTINGS, TOKEN, Clock, Killed, shown_records
from daimon.testing.data_template import superuser
from daimon.testing.data_world import DataDb, add_workspace, main_writes
from daimon.testing.discord_standin import BOT, GUILD, WorldServer, make_app
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

#: The stand-in's last day of messages; the schedule's clock starts an hour after it.
END = datetime(2026, 12, 1, tzinfo=UTC)
_BACK = (
    "UPDATE public.discord_rate_buckets SET refilled_at = refilled_at - make_interval(secs => :s) "
    "WHERE bot_id = :b"
)
_COOLED = (
    "UPDATE public.discord_rate_cooldowns SET until = until - make_interval(secs => :s) "
    "WHERE bot_id = :b"
)
#: Connections each login keeps: a worker, the tests' own reads and a second worker at once.
_POOL = 4
_BUDGET_TABLES = ("discord_rate_buckets", "discord_rate_cooldowns", "discord_rate_refusals")
#: Taken out and put back, never updated in place: a row moved back may meet one not yet moved.
_REFUSALS = (
    "WITH moved AS (DELETE FROM public.discord_rate_refusals WHERE bot_id = :b "
    "RETURNING bot_id, minute - make_interval(secs => :s) AS minute, count) "
    "INSERT INTO public.discord_rate_refusals (bot_id, minute, count) "
    "SELECT bot_id, minute, sum(count) FROM moved GROUP BY bot_id, minute"
)
_LISTING = (
    "SELECT parent_id, name, full_listed, listed_through, due, held_reason, held_since "
    "FROM data.parent_listings WHERE source_id = :s AND parent_id = :p"
)


#: Every column of every table of the store, and of the change journal, whose rows name who
#: made each change.
_TABLE_COLUMNS = """SELECT format('%I.%I', n.nspname, c.relname), c.relname, a.attname
  FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE (n.nspname = 'data' OR c.oid = 'public.change_journal'::regclass)
   AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped ORDER BY 2, 3"""


#: The tables, of those, that carry a workspace.
_WORKSPACE_TABLES = """SELECT format('%I.%I', n.nspname, c.relname) FROM pg_attribute a
  JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE a.attname = 'tenant_id' AND NOT a.attisdropped"""


async def traces(
    data_db: DataDb, *needles: str, workspace: TenantId | None = None
) -> dict[str, int]:
    """Each column of the store and the change journal, by `table.column`, with how many rows
    hold a needle in any case, counted by the server's superuser, whom no row rule hides
    anything from. With ``workspace``, only that workspace's rows of a table that carries
    one."""
    found: dict[str, int] = {}
    async with superuser(data_db.template.server, data_db.name) as su:
        scoped = set((await su.execute(text(_WORKSPACE_TABLES))).scalars())
        for qualified, table, column in (await su.execute(text(_TABLE_COLUMNS))).tuples():
            where = " OR ".join(
                f'CAST("{column}" AS text) ILIKE :n{i}' for i in range(len(needles))
            )
            args: dict[str, object] = {f"n{i}": f"%{n}%" for i, n in enumerate(needles)}
            if workspace is not None and qualified in scoped:
                where = f"({where}) AND tenant_id = :w"
                args["w"] = workspace
            count = f"SELECT count(*) FROM {qualified} WHERE {where}"
            if n := (await su.execute(text(count), args)).scalar_one():
                found[f"{table}.{column}"] = n
    return found


def always(info: Mapping[str, object]) -> bool:
    del info
    return True


@dataclass
class At:
    """At the `nth` time a run reaches `point` with `when(info)` true: run `then`, then kill
    the run or hold it until `go` is set."""

    point: PausePoint
    when: Callable[[Mapping[str, object]], bool] = always
    nth: int = 1
    kill: bool = False
    then: Callable[[Mapping[str, object]], Awaitable[None]] | None = None
    seen: int = 0
    reached: asyncio.Event = field(default_factory=asyncio.Event)
    go: asyncio.Event = field(default_factory=asyncio.Event)

    async def __call__(self, point: PausePoint, info: Mapping[str, object]) -> None:
        if point != self.point or not self.when(info):
            return
        self.seen += 1
        if self.seen != self.nth:
            return
        if self.then is not None:
            await self.then(info)
        if self.kill:
            raise Killed(point)
        self.reached.set()
        await self.go.wait()


@dataclass
class DiscordEnv:
    """One workspace with Demo chat on; its server is the stand-in; `source` is its started
    (or published) Discord source, once there is one."""

    app: AsyncEngine
    owner: AsyncEngine
    tenant: TenantId
    server: WorldServer
    source: SourceId | None = None
    clock: Clock = field(default_factory=lambda: Clock(END + timedelta(hours=1)))
    transport: httpx.AsyncBaseTransport = field(init=False)
    runner: DiscordRunner = field(init=False)

    def __post_init__(self) -> None:
        self.transport = httpx.ASGITransport(app=make_app(self.server))
        self.runner = DiscordRunner(sleep=self.budget_sleep)

    @property
    def runners(self) -> Mapping[ProviderKind, Runner]:
        return {"discord": self.runner}

    def store(self) -> Store:
        return Store(self.app, SETTINGS, now=self.clock.now)

    def worker(
        self,
        name: str = "w",
        *,
        budget: float = 600.0,
        pause: Pause = no_pause,
        transport: httpx.AsyncBaseTransport | None = None,
        token: SecretStr = TOKEN,
        store: Store | None = None,
    ) -> Worker:
        return Worker(
            store or self.store(),
            token,
            name,
            budget_seconds=budget,
            idle=0.0,
            transport=transport or self.transport,
            pause=pause,
            runners=self.runners,
        )

    def lease_source(self) -> SourceId:
        if self.source is None:
            raise AssertionError("no source started")
        return self.source

    async def once(self, worker: Worker | None = None) -> RunEnd | str:
        """One run of this source alone: other tests' sources share the database."""
        w = worker or self.worker()
        source = self.lease_source()
        if (self.tenant, source) not in await w.store.due():
            return "idle"
        lease = await w.store.take(self.tenant, source, w.name)
        return "idle" if lease is None else await w.run(lease)

    async def until_done(self, *, budget: float = 600.0, limit: int = 60) -> list[RunEnd | str]:
        """One worker's runs until nothing is due; any lease lapses first. A run that ends to
        continue moves the schedule's clock to its continuation, as time would."""
        await self.lapse()
        worker = self.worker(budget=budget)
        ends: list[RunEnd | str] = []
        for _ in range(limit):
            end = await self.once(worker)
            if end == "idle":
                return ends
            ends.append(end)
            if end == "continue":
                at = await self.value(
                    "SELECT continue_at FROM data.source_work WHERE source_id = :s"
                )
                if isinstance(at, datetime) and at > self.clock.at:
                    self.clock.at = at
        raise AssertionError(f"still due after {limit} runs: {ends[-5:]}")

    async def lapse(self) -> None:
        """The lease runs out, as when its worker dies: by the database's clock, which leases
        use, and the schedule's clock moves as far."""
        self.clock.advance(LEASE + timedelta(seconds=1))
        await self.sql(
            "UPDATE data.source_work SET lease_until = now() - interval '1 second' "
            "WHERE source_id = :s AND lease_until IS NOT NULL"
        )

    async def budget_sleep(self, seconds: float) -> None:
        """A wait on the bot's budget: its bucket, cooldowns and refusals move back by
        `seconds`."""
        async with self.owner.begin() as conn:
            for statement in (_BACK, _COOLED, _REFUSALS):
                await conn.execute(text(statement), {"s": seconds, "b": BOT})
        await asyncio.sleep(0)

    async def sql(self, statement: str, **params: object) -> None:
        async with self.app.begin() as conn:
            await scope(conn, self.tenant)
            args = {"s": self.source, "t": self.tenant, **params}
            await conn.execute(text(statement), args)

    async def value(self, statement: str, **params: object) -> object:
        async with self.app.begin() as conn:
            await scope(conn, self.tenant)
            got = await conn.execute(text(statement), {"s": self.source, **params})
            return got.scalar()

    async def feature(self, value: str | None) -> None:
        """Demo chat's workspace row: `on`, `off`, or none."""
        async with self.owner.begin() as conn:
            await conn.execute(
                text("DELETE FROM feature_values WHERE tenant_id = :t AND key = 'demo_workspace'"),
                {"t": self.tenant},
            )
            if value is not None:
                await conn.execute(
                    text(
                        "INSERT INTO feature_values (tenant_id, tier, key, value, locked, surface) "
                        "VALUES (:t, 'workspace', 'demo_workspace', :v, false, 'cli')"
                    ),
                    {"t": self.tenant, "v": value},
                )

    async def add_source(self, *, publication: str = "started") -> SourceId:
        """The server's source with its work row, as `start` writes them."""
        source = SourceId(uuid.uuid4())
        async with self.app.begin() as conn:
            await scope(conn, self.tenant)
            await conn.execute(
                text(
                    "INSERT INTO data.sources (id, tenant_id, kind, connection, publication) "
                    "VALUES (:i, :t, 'discord', :g, :p)"
                ),
                {"i": source, "t": self.tenant, "g": GUILD, "p": publication},
            )
            await conn.execute(
                text("INSERT INTO data.source_work (source_id, tenant_id) VALUES (:i, :t)"),
                {"i": source, "t": self.tenant},
            )
        self.source = source
        return source

    async def mark(self, channel: str, kind: MarkKind, day: date = NO_DAY) -> int:
        """A change Discord announced, written by the chat process's own writer: on every
        source of the workspace that copies the server. The rows written."""
        return await write_marks(
            self.app, self.tenant, GUILD, [MarkIn(channel, kind, day)], SETTINGS
        )

    async def debts(self) -> Debts:
        async with self.app.begin() as conn:
            await scope(conn, self.tenant)
            return await debts(conn, self.lease_source(), now=self.clock.now())

    async def marks(self) -> list[tuple[str, MarkKind, bool]]:
        """Each mark: its channel, kind and whether Discord refused its read."""
        owed = await self.debts()
        return [(m.channel_id, m.kind, m.refused_at is not None) for m in owed.marks]

    async def parent(self, parent_id: str) -> ParentListing | None:
        async with self.app.begin() as conn:
            await scope(conn, self.tenant)
            row = (await conn.execute(text(_LISTING), {"s": self.source, "p": parent_id})).first()
        return None if row is None else ParentListing.model_validate(row, from_attributes=True)

    async def stored(self) -> dict[str, str]:
        """Every day the store holds for the source but those held for review: `room@day` to
        its text."""
        async with self.app.begin() as conn:
            rows = await shown_records(conn, self.tenant, self.lease_source())
        return {f"{r.payload['room']}@{r.payload['day']}": "".join(r.body) for r in rows}

    async def lock_awaited(self, login: AsyncEngine | None = None) -> None:
        """Once a session of this database waits for a lock; at most 2 s. A login sees only
        its own sessions wait: the store's login by default."""
        waiting = text(
            "SELECT count(*) FROM pg_stat_activity "
            "WHERE datname = current_database() AND wait_event_type = 'Lock'"
        )
        async with (login or self.app).connect() as watch:
            for _ in range(200):
                if (await watch.execute(waiting)).scalar():
                    return
                await watch.rollback()
                await asyncio.sleep(0.01)
        raise AssertionError("nothing waited for the held lock")

    async def take(self, name: str = "held") -> Lease | None:
        return await self.store().take(self.tenant, self.lease_source(), name)


async def name_internal_roles(owner: AsyncEngine, tenant: TenantId) -> None:
    """The workspace's policy names an internal role, as its admins name them."""
    async with owner.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO tenant_access_policies (tenant_id, policy) "
                "VALUES (:t, CAST(:p AS jsonb))"
            ),
            {"t": tenant, "p": '{"internal_role_ids": ["9001"]}'},
        )


@asynccontextmanager
async def discord_env(
    data_db: DataDb,
    *,
    publication: str | None = "started",
    days: int = 3,
    per_day: int = 4,
    rooms: Collection[str] | None = None,
    permissions: bool = True,
) -> AsyncIterator[DiscordEnv]:
    """A new workspace over a new stand-in (only `rooms`, when named, for a narrow world);
    with `publication`, its source too; with `permissions`, its internal roles named and main's
    room facts published, fresh past any test's clock, as on a server set up for copied
    history. Its logins keep their connections, as a server's pool
    does, rather than open one per statement. The stand-in's bot starts with a fresh budget:
    the tests of a module share one database, one at a time."""
    use_role_prefix(data_db.template.prefix)
    t = data_db.template
    app, owner = (
        create_async_engine(t.url(role, data_db.name), pool_size=_POOL, max_overflow=0)
        for role in (t.app_role, t.migrate_role)
    )
    try:
        async with owner.begin() as conn:
            for table in _BUDGET_TABLES:
                await conn.execute(
                    text(f"DELETE FROM public.{table} WHERE bot_id = :b"), {"b": BOT}
                )
        env = DiscordEnv(
            app,
            owner,
            await add_workspace(owner),
            WorldServer(days, per_day, END, rooms=rooms),
        )
        await env.feature("on")
        if permissions:
            await name_internal_roles(owner, env.tenant)
            await main_writes(owner, env.tenant, fresh_until=END + timedelta(days=3650))
        if publication is not None:
            await env.add_source(publication=publication)
        yield env
    finally:
        await app.dispose()
        await owner.dispose()
