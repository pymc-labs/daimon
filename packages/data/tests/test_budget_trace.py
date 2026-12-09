"""Chat's report of the refused Discord answers it meets, to the background clients' budget.

Answers come from a local server through an aiohttp session that runs the trace, as
discord.py's HTTP client runs it (`http_trace`), and discord.py reads every body; the budget is
the migrated tables, written on main's own login through the trace's own engine. The writer
runs as the bot runs it, in a task group, until the test ends. Every wait is short: `wait` of
10 to 50 ms, and a store held for 1 s against a write bound of 0.4 s, in place of production's
0.5 s and 2 s; a clock that must move minutes or hours is a fake one.
"""

from __future__ import annotations

import asyncio
import secrets
import time
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta

import aiohttp
import pytest
import pytest_asyncio
import structlog.testing
from aiohttp import web
from aiohttp.test_utils import TestServer
from daimon.adapters.discord.budget_trace import (
    MAX_HELD,
    WRITE_TIMEOUT,
    BudgetTrace,
    OwnEngine,
    budget_trace,
)
from daimon.core.config import Settings
from daimon.core.ids import BotId
from daimon.core.limits.discord_budget import (
    GRANTED,
    REFUSAL_LIMIT,
    REFUSAL_WAIT,
    REFUSAL_WINDOW,
    Wait,
    any_workspace_on,
    bot_id,
    take,
)
from daimon.testing.data_world import DataDb, World, add_workspace
from sqlalchemy import event, text
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import AsyncAdaptedQueuePool, QueuePool

_DB = {"database": {"url": "postgresql+asyncpg://u:p@localhost/d"}}
_STORE = {"data_store": {"url": "postgresql+asyncpg://data:p@localhost/d"}}
SETTINGS = Settings.model_validate(_DB | _STORE)
#: The bound on the interval: a write lands within `wait` plus this of the one before.
SLACK = 0.04
#: The write bound in the tests that hold the store up: long enough that a loaded machine's
#: stalls do not decide them.
BOUND = 0.4


def _bot() -> BotId:
    return bot_id(str(10**17 + secrets.randbelow(9 * 10**17)))


@dataclass
class Discord:
    """A stand-in for Discord's answers, asked through a session that runs a trace."""

    server: TestServer

    async def ask(
        self, trace: BudgetTrace, status: int, headers: Mapping[str, str] = {}, body: str = ""
    ) -> float:
        """One request answered with `status`, `headers` and a JSON `body`, read as discord.py
        reads it; the seconds it took, the trace's callbacks included."""
        query = {"status": str(status), "body": body} | {f"h:{k}": v for k, v in headers.items()}
        async with aiohttp.ClientSession(trace_configs=[trace.config()]) as http:
            start = time.perf_counter()
            async with http.get(self.server.make_url("/answer"), params=query) as answer:
                assert await answer.text(encoding="utf-8") == body, "the caller reads it all"
            return time.perf_counter() - start


@asynccontextmanager
async def writing(trace: BudgetTrace) -> AsyncIterator[BudgetTrace]:
    """The trace's writer, run as the bot runs it while connected: in a task group, cancelled
    when the block ends."""
    async with asyncio.TaskGroup() as group:
        writer = group.create_task(trace.run())
        try:
            yield trace
        finally:
            _ = writer.cancel()


class Down:
    """The trace's sessions on a store that does not answer."""

    def __call__(self) -> AsyncSession:
        raise OSError("the store does not answer")

    def discard(self) -> None:
        pass

    async def aclose(self, timeout: float) -> None:
        pass


@dataclass
class Opens:
    """The trace's own engine, each session it opens counted at `clock`, with the engine it is
    on; the opens numbered in `fail` (from 1) fail as a store that does not answer."""

    own: OwnEngine
    fail: frozenset[int] = frozenset()
    clock: Callable[[], float] = time.perf_counter
    at: list[float] = field(default_factory=list[float])
    engines: list[int] = field(default_factory=list[int])

    def __call__(self) -> AsyncSession:
        self.at.append(self.clock())
        if len(self.at) in self.fail:
            raise OSError("the store does not answer")
        session = self.own()
        self.engines.append(id(session.bind))
        return session

    def discard(self) -> None:
        self.own.discard()

    async def aclose(self, timeout: float) -> None:
        await self.own.aclose(timeout)


def _login(data_db: DataDb) -> URL:
    t = data_db.template
    return t.url(t.migrate_role, data_db.name)


@pytest_asyncio.fixture
async def own(data_db: DataDb) -> AsyncIterator[Callable[[], OwnEngine]]:
    """The trace's own engine on main's login, as the bot builds it; each closed at the end."""
    made: list[OwnEngine] = []

    def make() -> OwnEngine:
        made.append(OwnEngine(_login(data_db).render_as_string(hide_password=False)))
        return made[-1]

    try:
        yield make
    finally:
        for engine in made:
            await engine.aclose(1)


@dataclass
class Pool:
    """Chat's pool, watched: how long each connection was out, and whether any was closed."""

    engine: AsyncEngine
    out: dict[int, float] = field(default_factory=dict[int, float])
    held: list[float] = field(default_factory=list[float])
    closed: list[bool] = field(default_factory=list[bool])

    def sessions(self) -> AsyncSession:
        return async_sessionmaker(self.engine)()

    def checkout(self, _conn: object, record: object, _proxy: object) -> None:
        self.out[id(record)] = time.perf_counter()

    def checkin(self, _conn: object, record: object) -> None:
        self.held.append(time.perf_counter() - self.out.pop(id(record)))

    def invalidate(self, *_: object) -> None:
        self.closed.append(True)


@asynccontextmanager
async def watched_pool(data_db: DataDb, size: int) -> AsyncIterator[Pool]:
    """A pool of `size` connections on main's login, each opened before it is watched."""
    engine = create_async_engine(
        _login(data_db),
        poolclass=AsyncAdaptedQueuePool,
        pool_size=size,
        max_overflow=0,
    )
    pool = Pool(engine)
    try:
        async with AsyncExitStack() as opened:
            for _ in range(size):
                session = await opened.enter_async_context(pool.sessions())
                _ = await session.execute(text("SELECT 1"))
        for name in ("checkout", "checkin", "invalidate"):
            event.listen(engine.sync_engine, name, getattr(pool, name))
        yield pool
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def discord() -> AsyncIterator[Discord]:
    async def answer(request: web.Request) -> web.Response:
        headers = {k[2:]: v for k, v in request.query.items() if k.startswith("h:")}
        body = request.query["body"]
        if body:
            headers["Content-Type"] = "application/json"
        return web.Response(status=int(request.query["status"]), headers=headers, text=body)

    app = web.Application()
    _ = app.router.add_get("/answer", answer)
    server = TestServer(app)
    await server.start_server()
    try:
        yield Discord(server)
    finally:
        await server.close()


@pytest_asyncio.fixture(autouse=True)
async def demo_chat_off(owner: AsyncEngine) -> None:
    """Each test starts with Demo chat set nowhere, so off everywhere by default."""
    await _set(owner, "DELETE FROM feature_values WHERE key = 'demo_workspace'")


async def _set(owner: AsyncEngine, sql: str, **params: object) -> None:
    async with owner.begin() as conn:
        _ = await conn.execute(text(sql), params)


async def _on(owner: AsyncEngine, world: World) -> None:
    await _set(
        owner,
        "INSERT INTO feature_values (tenant_id, tier, key, value, locked, surface) "
        "VALUES (:t, 'workspace', 'demo_workspace', 'on', false, 'cli')",
        t=world.tenant_id,
    )


def _minute(at: datetime) -> datetime:
    return at.replace(second=0, microsecond=0)


async def _database_now(owner: AsyncEngine) -> datetime:
    async with owner.begin() as conn:
        found = await conn.scalar(text("SELECT clock_timestamp()"))
    assert isinstance(found, datetime)
    return found


async def _refusals(owner: AsyncEngine, bot: BotId) -> int:
    async with owner.begin() as conn:
        found = await conn.scalar(
            text("SELECT coalesce(sum(count), 0) FROM discord_rate_refusals WHERE bot_id = :b"),
            {"b": bot},
        )
    return int(found or 0)


async def _cooled(owner: AsyncEngine, bot: BotId) -> bool:
    async with owner.begin() as conn:
        found = await conn.scalar(
            text("SELECT count(*) FROM discord_rate_cooldowns WHERE bot_id = :b"), {"b": bot}
        )
    return bool(found)


async def test_the_trace_flushes_within_its_interval_and_keeps_a_failed_batch(
    owner: AsyncEngine, world: World, own: Callable[[], OwnEngine]
) -> None:
    """A refused answer every 5 ms for 0.3 s: every write lands within `wait` plus 40 ms of
    the one before; the second fails, is kept and arrives with a later one; a 200 records
    nothing."""
    await _on(owner, world)
    bot, engine = _bot(), own()
    async with engine() as warm, warm.begin():  # the engine's connection, not measured
        assert await any_workspace_on(warm, SETTINGS)
    opens = Opens(engine, fail=frozenset({2}))
    async with writing(BudgetTrace(opens, SETTINGS, lambda: bot, wait=0.05)) as trace:
        first, sent = time.perf_counter(), 0
        while time.perf_counter() - first < 0.3:
            trace.record(429, retry_after=1.0, global_=True)
            trace.record(200)
            sent += 1
            await asyncio.sleep(0.005)
        await trace.settle()
    gaps = [b - a for a, b in zip([first, *opens.at], opens.at, strict=False)]
    assert opens.at[0] - first < 0.05 + SLACK and max(gaps) < 0.05 + SLACK, gaps
    assert trace.failures == 1 and trace.recorded == sent
    assert await _refusals(owner, bot) == sent and await _cooled(owner, bot)


async def test_once_the_last_workspace_is_off_the_trace_writes_nothing(
    owner: AsyncEngine, world: World, discord: Discord, own: Callable[[], OwnEngine]
) -> None:
    """Records made while Demo chat is on are written; records made then, with the last
    workspace turned off before their write, are dropped and nothing is written."""
    await _on(owner, world)
    bot = _bot()
    async with writing(BudgetTrace(own(), SETTINGS, lambda: bot, wait=0.01)) as trace:
        for status in (403,) * 10 + (200,) * 5:
            _ = await discord.ask(trace, status)
        await trace.settle()
    assert await _refusals(owner, bot) == 10
    async with writing(BudgetTrace(own(), SETTINGS, lambda: bot, wait=0.3)) as late:
        for _ in range(10):
            late.record(429)
        await _set(owner, "UPDATE feature_values SET value = 'off' WHERE key = 'demo_workspace'")
        await late.settle()
    assert await _refusals(owner, bot) == 10 and late.dropped == 10 and late.writes == 0


async def test_with_demo_chat_off_everywhere_refused_answers_write_no_row(
    owner: AsyncEngine, world: World, discord: Discord, own: Callable[[], OwnEngine]
) -> None:
    """A burst of refused answers inside one interval is one transaction, which reads the gate
    and writes nothing: never a statement for each answer."""
    bot, opens = _bot(), Opens(own())
    async with writing(BudgetTrace(opens, SETTINGS, lambda: bot, wait=0.05)) as trace:
        global_429 = {"Retry-After": "5", "X-RateLimit-Global": "true"}
        _ = await discord.ask(trace, 429, global_429)
        for _ in range(48):
            trace.record(403)
        _ = await discord.ask(trace, 403)
        await trace.settle()
    assert trace.recorded == 50 and trace.dropped == 50 and trace.writes == 0
    assert len(opens.at) == 1, "one gate read for the interval"
    assert await _refusals(owner, bot) == 0 and not await _cooled(owner, bot)


@pytest.mark.parametrize(
    "locked", ["discord_rate_refusals", "feature_values"], ids=["the_write", "the_gate"]
)
async def test_a_store_that_blocks_never_holds_chat_and_gets_the_rows_once_it_answers(
    owner: AsyncEngine,
    world: World,
    discord: Discord,
    data_db: DataDb,
    own: Callable[[], OwnEngine],
    locked: str,
) -> None:
    """While main's store holds the budget's table, or the table the gate reads, locked for
    1 s, the request with the refused answer and its callback finish in under 50 ms; each
    write ends at its bound and keeps its batch; the rows arrive at a later interval once the
    lock goes. Chat, using its whole pool of two all the while, never waits behind the writer
    and never lends it a connection; the database, not the trace, ends the statement, so the
    trace keeps its one connection whole and logs one line."""
    await _on(owner, world)
    bot, chat, opens = _bot(), list[float](), Opens(own())
    async with watched_pool(data_db, 2) as pool:
        trace = BudgetTrace(opens, SETTINGS, lambda: bot, wait=0.05, write_timeout=BOUND)
        with structlog.testing.capture_logs() as logs:
            async with writing(trace):
                async with owner.begin() as holder:
                    _ = await holder.execute(
                        text(f"LOCK TABLE public.{locked} IN ACCESS EXCLUSIVE MODE")
                    )
                    took = await discord.ask(trace, 403)
                    started = time.perf_counter()
                    while time.perf_counter() - started < 1.0:
                        asked = time.perf_counter()
                        async with pool.sessions() as one, pool.sessions() as two:
                            _ = await one.execute(text("SELECT count(*) FROM tenants"))
                            _ = await two.execute(text("SELECT count(*) FROM tenants"))
                        chat.append(time.perf_counter() - asked)
                        await asyncio.sleep(0.005)
                    failed = trace.failures
                await trace.settle()
                done = time.perf_counter() - started
        assert await _refusals(owner, bot) == 1 and trace.writes == 1
    assert took < 0.05, took
    assert failed >= 1 and done < 1.0 + 0.05 + BOUND + SLACK, (failed, done)
    failures = [e for e in logs if e["event"] == "discord.budget_trace.write_failed"]
    assert [(e["err_type"], e["suppressed"]) for e in failures] == [("DBAPIError", 0)], (
        "the database ended it, and the minute's other failures are not logged"
    )
    assert len(set(opens.engines)) == 1, "a statement the database ended leaves it whole"
    assert pool.out == {} and pool.closed == [] and len(pool.held) == 2 * len(chat)
    # Held behind the writer, a query would wait out a statement the database ends: 0.2 s or
    # more. Below that is a loaded machine's stall, never the writer.
    assert max(chat) < BOUND / 2, max(chat)


async def _waiting_on_a_lock(owner: AsyncEngine) -> None:
    """Until some statement of this database waits on a lock."""
    async with asyncio.timeout(1):
        while True:
            async with owner.begin() as conn:
                waiting = await conn.scalar(
                    text(
                        "SELECT count(*) FROM pg_stat_activity "
                        "WHERE datname = current_database() AND wait_event_type = 'Lock'"
                    )
                )
            if waiting:
                return
            await asyncio.sleep(0.005)


async def test_chat_takes_the_last_connection_of_its_pool_while_the_trace_waits_at_the_gate(
    owner: AsyncEngine, world: World, data_db: DataDb, own: Callable[[], OwnEngine]
) -> None:
    """Chat holds one connection of its pool of two while the trace's write waits on the
    gate's table, locked elsewhere: chat takes its last connection at once, and once the lock
    goes the trace writes while chat still holds its whole pool. None of chat's connections
    was ever the trace's."""
    await _on(owner, world)
    bot = _bot()
    async with watched_pool(data_db, 2) as pool:
        trace = BudgetTrace(own(), SETTINGS, lambda: bot, wait=0.01, write_timeout=1.0)
        async with writing(trace), pool.sessions() as first, AsyncExitStack() as whole:
            _ = await first.execute(text("SELECT 1"))
            async with owner.begin() as holder:
                _ = await holder.execute(
                    text("LOCK TABLE public.feature_values IN ACCESS EXCLUSIVE MODE")
                )
                trace.record(403)
                await _waiting_on_a_lock(owner)
                asked = time.perf_counter()
                last = await whole.enter_async_context(pool.sessions())
                _ = await last.execute(text("SELECT count(*) FROM tenants"))
                waited = time.perf_counter() - asked
            await asyncio.wait_for(trace.settle(), 2)
        assert await _refusals(owner, bot) == 1
    assert waited < 0.05, waited
    assert len(pool.held) == 2, "chat's two connections, and none of the trace's"


@dataclass
class Link:
    """Main's database behind a link that goes silent once asked: the first COMMIT sent after
    `stall` is set, and everything after it on that connection, is never delivered either
    way, as a network that drops a connection without closing it."""

    upstream: tuple[str, int]
    stall: bool = False
    stalled: bool = False
    opened: int = 0
    ends: list[asyncio.StreamWriter] = field(default_factory=list[asyncio.StreamWriter])

    async def serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.opened += 1
        up_reader, up_writer = await asyncio.open_connection(*self.upstream)
        self.ends += [writer, up_writer]
        silent = asyncio.Event()

        async def pump(src: asyncio.StreamReader, dst: asyncio.StreamWriter, out: bool) -> None:
            try:
                while chunk := await src.read(65536):
                    if out and self.stall and b"COMMIT" in chunk:
                        self.stall, self.stalled = False, True
                        silent.set()
                    if not silent.is_set():
                        dst.write(chunk)
                        await dst.drain()
            except OSError:
                pass
            finally:
                dst.close()

        _ = await asyncio.gather(pump(reader, up_writer, True), pump(up_reader, writer, False))


@asynccontextmanager
async def silent_link(data_db: DataDb) -> AsyncIterator[tuple[Link, str]]:
    """A `Link` to the test's database, and main's login through it."""
    url = _login(data_db)
    link = Link((url.host or "127.0.0.1", url.port or 5432))
    server = await asyncio.start_server(link.serve, "127.0.0.1", 0)
    port = int(server.sockets[0].getsockname()[1])
    try:
        yield link, url.set(host="127.0.0.1", port=port).render_as_string(hide_password=False)
    finally:
        server.close()
        for end in link.ends:
            end.close()
        await server.wait_closed()


async def test_a_commit_whose_answer_never_comes_ends_at_the_bound_and_the_next_write_reconnects(
    owner: AsyncEngine, world: World, data_db: DataDb
) -> None:
    """The link to the database goes silent as the write's COMMIT is sent: the write, its
    commit and cleanup included, ends at its bound; its connection is thrown away, and the
    next write opens a new one and writes the batch once."""
    await _on(owner, world)
    bot = _bot()
    async with silent_link(data_db) as (link, url):
        engine = OwnEngine(url)
        trace = BudgetTrace(engine, SETTINGS, lambda: bot, wait=0.01, write_timeout=BOUND)
        try:
            link.stall = True
            async with writing(trace):
                started = time.perf_counter()
                trace.record(403)
                await asyncio.wait_for(trace.settle(), BOUND + 1.0)
                took = time.perf_counter() - started
        finally:
            await trace.aclose(1)
        assert link.stalled and trace.failures == 1 and trace.writes == 1
        assert link.opened == 2, "a new connection after the silent one"
    assert await _refusals(owner, bot) == 1
    assert took < BOUND + 0.2, took


async def test_a_store_down_for_an_hour_logs_one_warning_a_minute() -> None:
    """With the store down for an hour of a fake clock and a write failing every 5 s, the
    trace logs one line a minute, each after the first with the failures it did not log."""
    now = [1000.0]
    trace = BudgetTrace(Down(), SETTINGS, _bot, clock=lambda: now[0])
    with structlog.testing.capture_logs() as logs:
        for _ in range(720):
            trace.record(403)
            await trace.flush()
            now[0] += 5
    warned = [e for e in logs if e["event"] == "discord.budget_trace.write_failed"]
    assert trace.failures == 720
    assert [e["suppressed"] for e in warned] == [0] + [11] * 59


async def test_the_bots_trace_writes_on_an_engine_of_one_connection_of_its_own() -> None:
    """Where a data store is set up, the bot's trace opens its sessions on an engine of its
    own on main's database URL, of one connection, built on the first write and dropped when
    it is closed."""
    engine = OwnEngine(str(SETTINGS.database.url))
    session = engine()
    try:
        bound = session.bind
        assert isinstance(bound, AsyncEngine) and isinstance(bound.pool, QueuePool)
        assert bound.url.render_as_string(hide_password=False) == str(SETTINGS.database.url)
        assert bound.pool.size() == 1 and bound.pool.timeout() == WRITE_TIMEOUT
        assert engine().bind is bound, "one engine until it is thrown away"
    finally:
        await session.close()
        await engine.aclose(1)
    assert engine().bind is not bound, "closed: the next write builds a new one"
    await engine.aclose(1)
    assert budget_trace(SETTINGS, _bot) is not None


@pytest.mark.parametrize("skew", [-180.0, 180.0], ids=["behind", "ahead"])
async def test_a_refusal_is_dated_on_the_databases_clock_whatever_chats_clock_says(
    owner: AsyncEngine, app: AsyncEngine, world: World, own: Callable[[], OwnEngine], skew: float
) -> None:
    """Chat's clock reads three minutes behind or ahead of the database's; the first write,
    120 s after the answers, fails and keeps its batch, and the next writes it 150 s after
    them: the count lands in the database's minute 150 s before that write, and the refusal
    window ends eleven minutes after that minute, on the database's clock."""
    await _on(owner, world)
    bot, now = _bot(), [time.monotonic() + skew]
    down_once = Opens(own(), fail=frozenset({1}), clock=lambda: now[0])
    trace = BudgetTrace(down_once, SETTINGS, lambda: bot, clock=lambda: now[0])
    for _ in range(REFUSAL_LIMIT):
        trace.record(403)
    now[0] += 120
    await trace.flush()
    assert trace.failures == 1 and trace.held == 1, "the first write failed and kept its batch"
    now[0] += 30
    before = await _database_now(owner)
    await trace.flush()
    after = await _database_now(owner)
    async with owner.begin() as conn:
        minute = await conn.scalar(
            text("SELECT minute FROM discord_rate_refusals WHERE bot_id = :b"), {"b": bot}
        )
    aged = {_minute(at - timedelta(seconds=150)) for at in (before, after)}
    assert minute in aged, (minute, aged)
    assert isinstance(minute, datetime)
    ends = minute + timedelta(minutes=1) + REFUSAL_WINDOW
    async with app.begin() as conn:
        just_in = ends - timedelta(microseconds=1)
        assert await take(conn, bot, "sync", now=just_in) == Wait(REFUSAL_WAIT, "refusals")
        assert await take(conn, bot, "sync", now=ends) == GRANTED


async def test_a_global_429_said_only_in_its_body_cools_the_bot(
    owner: AsyncEngine, world: World, discord: Discord, own: Callable[[], OwnEngine]
) -> None:
    """A 429 whose headers say nothing and whose body says ``"global": true`` writes the global
    cooldown, from the body discord.py reads, which reaches it whole; a route's 429 body writes
    none."""
    await _on(owner, world)
    bot, other = _bot(), _bot()
    for key, body in (
        (bot, '{"message": "You are being rate limited.", "retry_after": 5, "global": true}'),
        (other, '{"message": "You are being rate limited.", "retry_after": 5, "global": false}'),
    ):
        trace = BudgetTrace(own(), SETTINGS, lambda key=key: key, wait=0.01)
        async with writing(trace):
            _ = await discord.ask(trace, 429, body=body)
            await trace.settle()
        assert trace.recorded == 1 and await _refusals(owner, key) == 1
    assert await _cooled(owner, bot) and not await _cooled(owner, other)


async def test_a_kept_batch_drops_a_cooldown_once_over_and_counts_once_out_of_the_window() -> None:
    """With the store down, a kept batch is tried again only while it can still matter: the
    global cooldown is dropped once it is over, each count once its minute leaves the refusal
    window, and then nothing is left to write."""
    now = [1000.0]
    trace = BudgetTrace(Down(), SETTINGS, _bot, wait=0.01, clock=lambda: now[0])
    trace.record(429, retry_after=30, global_=True)
    await trace.flush()
    assert trace.held == 1 and trace.cooling
    now[0] += 31
    await trace.flush()
    assert trace.held == 1 and not trace.cooling
    now[0] += REFUSAL_WINDOW.total_seconds() + 60
    await trace.flush()
    assert trace.held == 0 and not trace.cooling and trace.failures == 2
    async with writing(trace):
        await asyncio.wait_for(trace.settle(), 1)


async def test_the_trace_holds_a_bounded_batch_when_the_clock_steps_back() -> None:
    """With the store down and a clock that steps two minutes back before each answer, the
    batch never holds more than `MAX_HELD` counts."""
    now = [1_000_000.0]
    trace = BudgetTrace(Down(), SETTINGS, _bot, clock=lambda: now[0])
    for i in range(200):
        now[0] -= 120
        trace.record((401, 403, 429)[i % 3])
        await trace.flush()
        assert trace.held <= MAX_HELD
    assert trace.held == MAX_HELD and trace.recorded == 200


async def test_the_gate_is_mains_resolver_over_every_live_discord_workspace(
    owner: AsyncEngine, world: World
) -> None:
    """On by the deployment where a workspace has no row of its own; a row of each workspace
    otherwise; nothing without a data store or under a deployment lock. Archived workspaces
    and other chat apps' do not count."""
    on = Settings.model_validate(_DB | _STORE | {"features": {"demo_workspace": "on"}})
    locked = Settings.model_validate(_DB | _STORE | {"features": {"demo_workspace": "off:locked"}})
    no_store = Settings.model_validate(_DB | {"features": {"demo_workspace": "on"}})
    sessions = async_sessionmaker(owner)

    async def gate(settings: Settings) -> bool:
        async with sessions() as session, session.begin():
            return await any_workspace_on(session, settings)

    assert not await gate(SETTINGS)
    assert await gate(on) and not await gate(no_store)
    await _set(
        owner,
        "INSERT INTO feature_values (tenant_id, tier, key, value, locked, surface) "
        "SELECT id, 'workspace', 'demo_workspace', 'off', false, 'cli' FROM tenants",
    )
    assert not await gate(on), "every workspace has turned it off"
    for kind in ("platform = 'slack'", "archived_at = now()"):
        other = await add_workspace(owner)
        await _set(owner, f"UPDATE tenants SET {kind} WHERE id = :t", t=other)
        await _set(
            owner,
            "INSERT INTO feature_values (tenant_id, tier, key, value, locked, surface) "
            "VALUES (:t, 'workspace', 'demo_workspace', 'on', false, 'cli')",
            t=other,
        )
        assert not await gate(SETTINGS), kind
    await _set(
        owner,
        "UPDATE feature_values SET value = 'on' WHERE key = 'demo_workspace' AND tenant_id = :t",
        t=world.tenant_id,
    )
    assert await gate(SETTINGS) and not await gate(locked)
