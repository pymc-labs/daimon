"""Time the copy's reads at a given size, by hand, and print each against its gate.

    uv run python scripts/measure_read_cost.py --rooms N --people N \\
        [--threads N] [--days N] [--chunks N] [--listed 64] [--runs 20] [--explain] [--keep]

The server is the one `DAIMON_DATABASE__TEST_URL` names, with its superuser, as the data
store's tests use it: a preview lane's own database server, never production's. The script
makes a database and logins of its own under one prefix (`DAIMON_DATA_TEST_PREFIX`, `dt_` by
default, and a random part), migrates it, and fills it as the copy fills it for one Discord
server: `--rooms` rooms and `--people` people, `--threads` threads spread over the rooms,
each holding days its parent's readers read, `--days` stored days spread over the rooms and
threads, and `--chunks` chunks of about 1,000 characters of made-up words. For the gate, give
the rooms, threads and people of the real server and scale only the days and the chunks: the
set stands for that server grown over time. Sizes are given each run, never kept here.

Each timing runs `--runs` times after two warm-ups and prints its p50 and p95 in ms:

Each read is timed whole, as server history's read tool makes it: the asker's audience built
from the directory, main's per-room rule read on the read's own connection, the read, and at
its release main's facts checked and the audience built again under that rule.

- the newest read for the widest reader (every room), a middle one (about half) and a narrow
  one (two rooms), each asking in their own direct chat. Gate: the widest under 1 s at p95.
- a word search for the same three. Reported, not gated: no index can be used under the row
  rule, so its time grows with what the asker may read.
- one step of the slow re-check of older days, as the copy's own login. Over 1 s at p95:
  look each room's day up by its key instead.
- the newest read asked in a room that lists `--listed` people, whose readers are looked up
  together, in one statement, at the open and again at the release. Gate: under 100 ms at p95.

Search by meaning is off in this stage, so nothing here times it.

`--explain` prints, in each timing's first warm-up, every statement the step sends with its
`EXPLAIN (ANALYZE, BUFFERS)`, taken in a savepoint rolled back at once so it changes nothing;
a statement EXPLAIN cannot take (SET, RESET) is printed without a plan.

It drops every database and login it made at the end, whichever step failed, unless
`--keep`: those under its prefix, and main's two unprefixed roles when it had to make them.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import statistics
import time
import uuid
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from datetime import time as midnight
from functools import partial
from itertools import accumulate

from daimon.adapters.mcp.demo_ports import main_room_policy
from daimon.adapters.mcp.tools._channel_policy import ChannelReadPolicy
from daimon.core.audience import AccessExpr, AudienceContext, as_given, room_holder, scope
from daimon.core.audience_facts import AudienceChannel, AudienceMember
from daimon.core.authz import Subject
from daimon.core.channel_visibility import (
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
    DiscordOverwrite,
)
from daimon.core.config import Settings
from daimon.core.data_store.roles import use_role_prefix
from daimon.core.directory import (
    AskedFrom,
    DirectMessage,
    DiscordDirectory,
    build_audience,
    discord_directory,
    publish_discord_directory,
)
from daimon.core.executing_agent import needs_executing_agent
from daimon.core.ids import RoomKey, SourceId, TenantId, discord_room
from daimon.data.copy import REWALK_DAYS, Store, day_id
from daimon.data.read_tool import MAX_RECORDS, DemoRead, read_demo
from daimon.data.store import CHAT_WINDOW, intern
from daimon.testing.data_template import (
    MAIN_ROLES,
    DataTemplate,
    build_template,
    drop_template,
    run_prefix,
    superuser,
)
from daimon.testing.data_world import add_workspace, call_receipt, main_writes
from sqlalchemy import URL, Connection, event, make_url, text
from sqlalchemy.engine.interfaces import DBAPICursor
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

GUILD = "700000000000000001"
_ROOM, _PERSON, _CHAT, _THREAD = 710_000, 720_000, 730_000, 740_000
_READ = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
#: The three askers, by person number, and how much of the server each reads.
READERS = {"widest": 0, "middle": 1, "narrow": 2}
#: The rooms the busy room's and the open room's numbers.
BUSY, OPEN = 0, 1
CHUNK_CHARS = 1_000
_BATCH = 2_000
NEWEST_UNDER_MS = 1_000.0
SWEEP_OVER_MS = 1_000.0
BUILD_OVER_MS = 100.0


@dataclass(frozen=True, slots=True)
class Size:
    """The data set: one server's rooms and people, its stored days and chunks, how many
    people the busy room lists, and its threads. Places are the rooms, then the threads."""

    rooms: int
    people: int
    days: int
    chunks: int
    listed: int
    threads: int = 0

    @property
    def places(self) -> int:
        """Rooms and threads: each holds days of its own."""
        return self.rooms + self.threads

    def parent(self, place: int) -> int:
        """The room whose readers read the place: a thread's parent, else the room itself."""
        return place if place < self.rooms else (place - self.rooms) % self.rooms

    def channel(self, place: int) -> str:
        """The place's own channel id: a room's, or a thread's."""
        return channel_id(place) if place < self.rooms else str(_THREAD + place - self.rooms)

    def key(self, place: int) -> RoomKey:
        """The place's room key, as the copy keys it."""
        parent = channel_id(self.parent(place))
        return discord_room(GUILD, parent, None if place < self.rooms else self.channel(place))

    def problem(self) -> str | None:
        """Why this size cannot be built, or None."""
        if self.rooms < 2:
            return "--rooms must be at least 2"
        if self.people <= max(2, self.listed):
            return "--people must be over 2 and over --listed, or the busy room is everyone's"
        if self.threads < 0:
            return "--threads cannot be negative"
        if not self.places <= self.days <= self.chunks:
            return (
                "need --rooms + --threads <= --days <= --chunks: every room and thread a day, "
                "every day a chunk"
            )
        return None

    def days_of(self, place: int) -> int:
        """How many stored days a room or thread holds: the days spread evenly, the first
        places taking what is left over."""
        base, extra = divmod(self.days, self.places)
        return base + (place < extra)

    def chunks_of(self, nth: int) -> int:
        """How many chunks the `nth` stored day holds, counted over every room in turn."""
        base, extra = divmod(self.chunks, self.days)
        return base + (nth < extra)

    def reads(self, person: int, room: int) -> bool:
        """Who may read a room: everyone the open room; the busy room's first `listed`
        people; the widest reader every room, the middle one every other, the narrow one only
        those two; anyone else every fourth room."""
        if room == OPEN:
            return True
        if room == BUSY:
            return person < self.listed
        match person:
            case 0:
                return True
            case 1:
                return room % 2 == 0
            case 2:
                return False
            case _:
                return (room + person) % 4 == 0


def channel_id(room: int) -> str:
    return str(_ROOM + room)


def user_id(person: int) -> str:
    return str(_PERSON + person)


def chat_id(person: int) -> str:
    """The asker's own direct chat with the bot."""
    return str(_CHAT + person)


def server_directory(size: Size, read_at: datetime) -> DiscordDirectory:
    """The directory of a server of `size`, mapped from its Discord facts as main's read gives
    them: the open room by the everyone role, every other room by one member overwrite per
    reader."""
    deny = DiscordOverwrite(GUILD, 0, 0, DISCORD_VIEW_CHANNEL)
    channels = [
        AudienceChannel(
            channel_id(room),
            0,
            f"room-{room}",
            overwrites=()
            if room == OPEN
            else (
                deny,
                *(
                    DiscordOverwrite(user_id(p), 1, _READ, 0)
                    for p in range(size.people)
                    if size.reads(p, room)
                ),
            ),
        )
        for room in range(size.rooms)
    ]
    return discord_directory(
        guild_id=GUILD,
        role_permissions={GUILD: _READ},
        channels=channels,
        members=[AudienceMember(user_id(p), frozenset()) for p in range(size.people)],
        direct_messages=[DirectMessage(chat_id(p), user_id(p)) for p in READERS.values()],
        read_at=read_at,
    )


def percentiles(samples: Sequence[float]) -> tuple[float, float]:
    """p50 and p95, in the samples' unit."""
    ordered = sorted(samples)
    p95 = ordered[min(len(ordered) - 1, round(0.95 * (len(ordered) - 1)))]
    return statistics.median(ordered), p95


def timing_line(name: str, samples: Sequence[float], gate: str) -> str:
    p50, p95 = percentiles(samples)
    return f"{name:<44} p50 {p50:8.1f} ms  p95 {p95:8.1f} ms  {gate}"


def under(samples: Sequence[float], limit: float, *, over_means: str) -> str:
    """The gate's verdict: p95 under `limit` ms passes; otherwise what follows."""
    p95 = percentiles(samples)[1]
    return f"under {limit:g} ms: pass" if p95 < limit else f"over {limit:g} ms: {over_means}"


# --- the data set ---------------------------------------------------------------------


def vocabulary(rnd: random.Random, words: int = 4_000) -> list[str]:
    """Made-up words of two to four syllables, none twice."""
    syllables = [c + v for c in "bdfgklmnprstvz" for v in ("a", "e", "i", "o", "u", "ai", "or")]
    found: dict[str, None] = {}
    while len(found) < words:
        found["".join(rnd.choices(syllables, k=rnd.randint(2, 4)))] = None
    return list(found)


@dataclass
class Text:
    """Chunks of about `CHUNK_CHARS` characters, their words drawn by rank (a few common, most
    rare), as people write."""

    rnd: random.Random
    words: list[str]

    def __post_init__(self) -> None:
        self._weights: list[float] = list(accumulate(1 / (n + 1) for n in range(len(self.words))))

    def chunk(self) -> str:
        out = " ".join(self.rnd.choices(self.words, cum_weights=self._weights, k=140))
        return out[:CHUNK_CHARS]

    @property
    def searched(self) -> str:
        """A word of middling rank: found in many days, not in most."""
        return self.words[40]


@dataclass(frozen=True, slots=True)
class Seeded:
    tenant: TenantId
    source: SourceId
    last_day: date
    word: str


_SOURCE = (
    "INSERT INTO data.sources (id, tenant_id, kind, connection, publication) "
    "VALUES (:i, :t, 'discord', :g, 'published')"
)
#: A copy past its first: inventoried, its next passes not yet due.
_WORK = (
    "INSERT INTO data.source_work (source_id, tenant_id, first_copy, server_channels, "
    "new_due_at, rewalk_due_at) VALUES (:i, :t, false, :n, now() + interval '15 minutes', "
    "now() + interval '1 day')"
)
_POSITIONS = (
    "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id, "
    "committed_day, scanned_head, state) SELECT :s, :t, k, c, :d, '1', 'scanned' "
    "FROM unnest(CAST(:k AS text[]), CAST(:c AS text[])) AS p(k, c)"
)
_FEATURE = (
    "INSERT INTO feature_values (tenant_id, tier, key, value, locked, surface) "
    "VALUES (:t, 'workspace', 'server_history', 'on', false, 'cli')"
)
#: The copy's own insert (`write_record`), a batch at a time.
_RECORDS = (
    "INSERT INTO data.records (id, tenant_id, source_id, kind, acl, occurred_at, title, "
    "payload, body) SELECT i, :t, :s, :k, a, o, n, CAST(p AS jsonb), CAST(b AS jsonb) "
    "FROM unnest(CAST(:i AS uuid[]), CAST(:a AS integer[]), CAST(:o AS timestamptz[]), "
    "CAST(:n AS text[]), CAST(:p AS text[]), CAST(:b AS text[])) AS r(i, a, o, n, p, b)"
)
_CHUNKS = (
    "INSERT INTO data.chunks (id, record_id, tenant_id, source_id, kind, acl, occurred_at, "
    "ord, text, word_handling) SELECT i, r, :t, s.id, :k, a, o, d, x, s.word_handling "
    "FROM unnest(CAST(:i AS uuid[]), CAST(:r AS uuid[]), CAST(:a AS integer[]), "
    "CAST(:o AS timestamptz[]), CAST(:d AS integer[]), CAST(:x AS text[])) "
    "AS c(i, r, a, o, d, x), data.sources s WHERE s.id = :s"
)


@dataclass
class _Batch:
    records: dict[str, list[object]]
    chunks: dict[str, list[object]]

    @classmethod
    def empty(cls) -> _Batch:
        return cls({k: [] for k in "iaonpb"}, {k: [] for k in "iraodx"})


def _days(size: Size, last_day: date) -> Iterator[tuple[int, date]]:
    """Every stored day, place by place, newest first."""
    for place in range(size.places):
        for back in range(size.days_of(place)):
            yield place, last_day - timedelta(days=back)


async def seed(app: AsyncEngine, owner: AsyncEngine, size: Size, rnd: random.Random) -> Seeded:
    """One server's copy at `size`, written as the copy's own login writes it, and its
    directory published for main's current facts."""
    tenant = await add_workspace(owner)
    source = SourceId(uuid.uuid4())
    last_day = datetime.now(UTC).date() - timedelta(days=1)
    async with owner.begin() as conn:
        await conn.execute(text(_FEATURE), {"t": tenant})
    places = {place: size.key(place) for place in range(size.places)}
    async with app.begin() as conn:
        await scope(conn, tenant)
        await conn.execute(text(_SOURCE), {"i": source, "t": tenant, "g": GUILD})
        await conn.execute(text(_WORK), {"i": source, "t": tenant, "n": size.rooms})
        args = {"k": list(places.values()), "c": [size.channel(p) for p in places]}
        await conn.execute(text(_POSITIONS), {"s": source, "t": tenant, "d": last_day, **args})
    generation, changes, withdrawals = await main_writes(owner, tenant)
    async with app.begin() as conn:

        async def copies(_conn: AsyncConnection) -> bool:
            return True

        written = await publish_discord_directory(
            conn,
            tenant,
            server_directory(size, datetime.now(UTC)),
            main_mark=(generation, changes),
            main_withdrawals=withdrawals,
            copies=copies,
        )
        if written != "written":
            raise SystemExit(f"the directory was not written: {written}")
    text_of = Text(rnd, vocabulary(rnd))
    await _write_days(app, tenant, source, size, last_day, text_of)
    return Seeded(tenant, source, last_day, text_of.searched)


async def _write_days(
    app: AsyncEngine,
    tenant: TenantId,
    source: SourceId,
    size: Size,
    last_day: date,
    text_of: Text,
) -> None:
    """Each place's days, held as the copy holds them: a thread's by its parent room."""
    async with app.begin() as conn:
        acl = {
            room: await intern(conn, tenant, source, AccessExpr.of([room_holder(size.key(room))]))
            for room in range(size.rooms)
        }
    batch, started = _Batch.empty(), time.monotonic()
    for nth, (place, day) in enumerate(_days(size, last_day)):
        key, held = size.key(place), acl[size.parent(place)]
        rid = day_id(source, key, day)
        at = datetime.combine(day, midnight.min, UTC)
        parts = [text_of.chunk() for _ in range(size.chunks_of(nth))]
        payload = {
            "room": key,
            "day": day.isoformat(),
            "messages": 20,
            "channel": size.channel(place),
        }
        for column, value in zip(
            "iaonpb",
            (rid, held, at, f"place-{place} {day}", json.dumps(payload), json.dumps(parts)),
            strict=True,
        ):
            batch.records[column].append(value)
        for ord_, part in enumerate(parts):
            for column, value in zip(
                "iraodx", (uuid.uuid5(rid, str(ord_)), rid, held, at, ord_, part), strict=True
            ):
                batch.chunks[column].append(value)
        if len(batch.records["i"]) >= _BATCH:
            await _flush(app, tenant, source, batch)
            print(f"  {nth + 1:,} of {size.days:,} days, {time.monotonic() - started:.0f} s")
            batch = _Batch.empty()
    await _flush(app, tenant, source, batch)


async def _flush(app: AsyncEngine, tenant: TenantId, source: SourceId, batch: _Batch) -> None:
    if not batch.records["i"]:
        return
    fixed = {"t": tenant, "s": source, "k": CHAT_WINDOW}
    async with app.begin() as conn:
        await scope(conn, tenant)
        await conn.execute(text(_RECORDS), {**fixed, **batch.records})
        await conn.execute(text(_CHUNKS), {**fixed, **batch.chunks})


# --- the timings ------------------------------------------------------------------------


_EXPLAINED = frozenset({"SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "VALUES"})


class Plans:
    """With `--explain`: each statement sent on `engine` while a step is named, printed with
    its `EXPLAIN (ANALYZE, BUFFERS)`. ANALYZE runs the statement, so the plan is taken in a
    savepoint that is rolled back at once: nothing it does stays."""

    def __init__(self, engine: AsyncEngine) -> None:
        self.step: str | None = None
        event.listen(engine.sync_engine, "before_cursor_execute", self._before)

    @contextmanager
    def of(self, step: str) -> Iterator[None]:
        print(f"\n=== the statements of: {step}")
        self.step = step
        try:
            yield
        finally:
            self.step = None

    def _before(
        self,
        conn: Connection,
        cursor: DBAPICursor,
        statement: str,
        parameters: Sequence[object] | Mapping[str, object] | None,
        _context: object,
        executemany: bool,
    ) -> None:
        if self.step is None or executemany:
            return
        print(f"\n{' '.join(statement.split())}")
        if statement.split(None, 1)[0].upper() not in _EXPLAINED:
            return
        failed: type[Exception] = conn.dialect.loaded_dbapi.Error
        cursor.execute("SAVEPOINT measure_plan")
        try:
            cursor.execute(f"EXPLAIN (ANALYZE, BUFFERS) {statement}", parameters)
            for (line,) in cursor.fetchall():
                print(f"  {line}")
        except failed as exc:
            print(f"  not explained: {exc}")
        finally:
            cursor.execute("ROLLBACK TO SAVEPOINT measure_plan")
            cursor.execute("RELEASE SAVEPOINT measure_plan")


@dataclass(frozen=True, slots=True)
class Runs:
    """How many timed runs each step gets, and where its statements' plans go, if anywhere."""

    count: int
    plans: Plans | None = None


async def timed(runs: Runs, name: str, step: Callable[[], Awaitable[object]]) -> list[float]:
    """`step`'s time in ms, `runs.count` times after two warm-ups; the first warm-up prints
    its statements' plans when asked."""
    out: list[float] = []
    for n in range(runs.count + 2):
        start = time.perf_counter()
        if n == 0 and runs.plans is not None:
            with runs.plans.of(name):
                await step()
        else:
            await step()
        if n >= 2:
            out.append((time.perf_counter() - start) * 1000)
    return out


def _asked(person: int, channel: str) -> AskedFrom:
    return AskedFrom("discord", GUILD, channel, None, user_id(person))


def _place(room: RoomKey) -> tuple[str, str | None]:
    """A room key's channel and parent channel, as main's per-room rule takes them."""
    channel, _, thread = room.rsplit(":", 1)[1].partition("/")
    return (thread, channel) if thread else (channel, None)


async def product_read(
    app: AsyncEngine, tenant: TenantId, asked: AskedFrom, query: str | None
) -> DemoRead:
    """One read as server history's read tool makes it (`caller_of`, then `read_demo`): the
    audience from the directory, carrying main's per-room rule for the place, read on the
    read's own connection, and the same build to run again at the read's release."""
    subject = Subject(platform_user_id=asked.user_id)

    async def room_rule(conn: AsyncConnection, now: datetime) -> Callable[[RoomKey], bool]:
        policy = await main_room_policy(conn, tenant, now=now)
        if needs_executing_agent(policy):
            return lambda _room: False  # no executing agent here
        read = ChannelReadPolicy(
            policy=policy, origin_channel_ids=frozenset({asked.channel_id}), subject=subject
        )
        return lambda room: read.allows(*_place(room))

    async def build(
        bind: AsyncEngine | AsyncConnection, _released: AudienceContext | None = None
    ) -> AudienceContext | None:
        found = await build_audience(bind, tenant, asked, now=datetime.now(UTC), rebuild=build)
        return None if found is None else found.with_room_rule(room_rule)

    audience = await build(app)
    if audience is None:
        raise SystemExit(f"{asked.user_id} in {asked.channel_id} has no audience")
    return await read_demo(app, audience, query=query, receipt=call_receipt(tenant))


async def measure(
    app: AsyncEngine, settings: Settings, seeded: Seeded, size: Size, runs: Runs
) -> list[str]:
    """Every timing, as the lines to print."""
    tenant = seeded.tenant
    lines: list[str] = []
    for kind, query in (("newest read", None), (f'word search "{seeded.word}"', seeded.word)):
        for name, person in READERS.items():
            asked = _asked(person, chat_id(person))
            got = await product_read(app, tenant, asked, query)
            if name == "widest" and query is None:
                if len(got.records) < MAX_RECORDS:
                    raise SystemExit(f"the widest reader's newest read found {len(got.records)}")
                lines.extend(f"the widest reader is told: {line}" for line in got.notice())
            label = f"{kind}, {name} reader"
            samples = await timed(runs, label, partial(product_read, app, tenant, asked, query))
            gate = "reported"
            if query is None and name == "widest":
                gate = under(samples, NEWEST_UNDER_MS, over_means="the read is too slow")
            lines.append(timing_line(label, samples, gate))
    lines.append(await _sweep(app, settings, seeded, runs))
    busy = _asked(READERS["widest"], channel_id(BUSY))
    found = await build_audience(app, tenant, busy, now=datetime.now(UTC), rebuild=as_given)
    listed = None if found is None or found.room_readers is None else len(found.room_readers)
    if listed != size.listed:
        raise SystemExit(f"the busy room lists {listed} readers, not {size.listed}")
    label = f"newest read in a room listing {size.listed}"
    samples = await timed(runs, label, partial(product_read, app, tenant, busy, None))
    gate = under(samples, BUILD_OVER_MS, over_means="the listed readers' lookup is too slow")
    lines.append(timing_line(label, samples, gate))
    return lines


async def _sweep(app: AsyncEngine, settings: Settings, seeded: Seeded, runs: Runs) -> str:
    store = Store(app, settings)
    lease = await store.take(seeded.tenant, seeded.source, "measure")
    if lease is None:
        raise SystemExit("the copy's login could not take the source")
    try:
        await store.sweep_start(lease, seeded.last_day - timedelta(days=REWALK_DAYS + 1))
        schedule = await store.schedule(lease)
        if await store.next_sweep(lease, schedule, ()) is None:
            raise SystemExit("the sweep found no stored day")
        step = partial(store.next_sweep, lease, schedule, ())
        samples = await timed(runs, _SWEEP, step)
    finally:
        await store.release(lease)
    gate = under(samples, SWEEP_OVER_MS, over_means="look each room's day up by its key")
    return timing_line(_SWEEP, samples, gate)


_SWEEP = "one step of the re-check of older days"


# --- the run ----------------------------------------------------------------------------


class _Args(argparse.Namespace):
    """Parsed arguments: annotations only, so argparse fills in every default."""

    rooms: int
    people: int
    threads: int
    days: int
    chunks: int
    listed: int
    runs: int
    explain: bool
    keep: bool


async def run(size: Size, runs: int, *, explain: bool, keep: bool) -> None:
    """Set up, measure and drop what it made, whichever step fails."""
    t = DataTemplate(make_url(os.environ["DAIMON_DATABASE__TEST_URL"]), run_prefix(), "head")
    use_role_prefix(t.prefix)
    made = await _missing(t.server, MAIN_ROLES)
    try:
        _ = await build_template(t.server, t.prefix, t.revision)
        await _measure_on(t, size, runs, explain=explain)
    finally:
        if keep:
            print(f"kept: every database and login under {t.prefix}, and {', '.join(made)}")
        else:
            await drop_template(t)
            print(f"dropped every database and login under {t.prefix}")
            print(await _drop_made(t.server, made))


async def _missing(server: URL, roles: Sequence[str]) -> list[str]:
    """Which of main's own roles the server lacks: the set-up makes them, and they go after."""
    async with superuser(server) as su:
        found = await su.execute(
            text("SELECT rolname FROM pg_roles WHERE rolname = ANY(:r)"), {"r": list(roles)}
        )
        have = set(found.scalars().all())
    return [role for role in roles if role not in have]


async def _drop_made(server: URL, roles: Sequence[str]) -> str:
    """Drop main's roles the set-up made. Their names carry no prefix, as main's migrations
    name them, so a run on the same server since may use one: that one is left, and said."""
    left: list[str] = []
    for role in roles:
        try:
            async with superuser(server) as su:
                await su.execute(text(f"DROP ROLE IF EXISTS {role}"))
        except DBAPIError:
            left.append(role)
    if left:
        return f"left {', '.join(left)}: another database on the server uses it"
    if not roles:
        return "main's own roles were there before it ran, and are left as they were"
    return f"dropped {', '.join(roles)}, which it made"


async def _measure_on(t: DataTemplate, size: Size, runs: int, *, explain: bool) -> None:
    app_url, owner_url = (t.url(role, t.template) for role in (t.app_role, t.migrate_role))
    app = create_async_engine(app_url, pool_size=2)
    owner = create_async_engine(owner_url, pool_size=1)
    try:
        started = time.monotonic()
        seeded = await seed(app, owner, size, random.Random(7))
        async with superuser(t.server, t.template) as su:
            await su.execute(text("ANALYZE"))
        print(f"seeded in {time.monotonic() - started:.0f} s")
        url = app_url.render_as_string(hide_password=False)
        settings = Settings.model_validate(
            {
                "database": {"url": url},
                "data_store": {"url": url},
                "features": {"server_history": "on"},
            }
        )
        print(
            f"A server of {size.rooms:,} rooms, {size.threads:,} threads and {size.people:,} "
            "people, grown over time to "
            f"{size.days:,} stored days and {size.chunks:,} chunks of about {CHUNK_CHARS:,} "
            f"characters; {runs} runs each."
        )
        timing = Runs(runs, Plans(app) if explain else None)
        for line in await measure(app, settings, seeded, size, timing):
            print(line)
    finally:
        await app.dispose()
        await owner.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--rooms", type=int, required=True, help="the server's rooms")
    parser.add_argument("--people", type=int, required=True, help="the server's people")
    parser.add_argument("--threads", type=int, default=0, help="threads that hold days")
    parser.add_argument("--days", type=int, default=3_000, help="stored days in all")
    parser.add_argument("--chunks", type=int, default=6_000, help="chunks in all")
    parser.add_argument("--listed", type=int, default=64, help="people the busy room lists")
    parser.add_argument("--runs", type=int, default=20, help="timed runs of each read")
    parser.add_argument("--explain", action="store_true", help="print each statement's plan")
    parser.add_argument("--keep", action="store_true", help="keep the database afterwards")
    args = parser.parse_args(namespace=_Args())
    size = Size(args.rooms, args.people, args.days, args.chunks, args.listed, args.threads)
    if (problem := size.problem()) is not None:
        parser.error(problem)
    asyncio.run(run(size, args.runs, explain=args.explain, keep=args.keep))


if __name__ == "__main__":
    main()
