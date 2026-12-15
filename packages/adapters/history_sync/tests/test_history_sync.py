"""The history copy worker against a fake Discord at the HTTP boundary and a real history
store, written through the store's own writer login.

Each test builds a store in a schema of its own with role names of its own, commits it, and
drops it after. The worker's store engine is the production one (`writer_engine`); it logs in
as the test's superuser and switches to the test's `sync_writer` role on every connection, so
every write goes through what that login may do and nothing more. No test waits: Discord's
rate-limit waits go through an injected sleep or end on the stop event.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import pytest_asyncio
import structlog
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.adapters.history_sync import main as worker_main
from daimon.adapters.history_sync.discord_source import READ, DiscordReader
from daimon.adapters.history_sync.store import writer_engine
from daimon.adapters.history_sync.worker import HistorySync
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import (
    DatabaseSettings,
    DiscordSettings,
    HistorySyncSettings,
    ObservabilitySettings,
    Settings,
)
from daimon.core.features import snapshot
from daimon.core.logging_setup import configure_log_level
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.tenants import delete_tenant
from daimon.testing.factories import make_tenant
from daimon.testing.migrations import load_migration
from pydantic import SecretStr
from sqlalchemy import Connection, event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

STORE = load_migration("history_store")
CHAT = load_migration("history_chat_copy")
GUILD = "800000000000000001"
BOT = "900000000000000001"
START = datetime(2026, 3, 2, 9, 0, tzinfo=UTC)
GENERAL, NEWS, VOICE, FORUM, CATEGORY, SECRET = "10", "11", "12", "13", "14", "15"
PUBLIC, PRIVATE, FORUM_POST, SECRET_THREAD = "20", "21", "22", "23"
ROOM = f"discord:{GUILD}:"


# --- a fake Discord ---------------------------------------------------------------------


@dataclass
class FakeDiscord:
    """A server's rooms, threads and messages, served as Discord's REST API serves them:
    a page of messages after an id, newest first. `after_page` runs after a room's page is
    served, as something that happens meanwhile."""

    channels: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    threads: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    messages: dict[str, list[dict[str, Any]]] = field(
        default_factory=dict[str, list[dict[str, Any]]]
    )
    forbidden: set[str] = field(default_factory=set[str])
    busy_once: dict[str, float] = field(default_factory=dict[str, float])
    after_page: dict[str, Callable[[], None]] = field(default_factory=dict[str, Callable[[], None]])
    requests: list[httpx.Request] = field(default_factory=list[httpx.Request])
    _next: int = 1000

    def say(
        self,
        room: str,
        content: str,
        *,
        kind: int = 0,
        at: datetime = START,
        files: tuple[str, ...] = (),
    ) -> str:
        self._next += 1
        msg_id = str(self._next)
        self.messages.setdefault(room, []).append(
            {
                "id": msg_id,
                "type": kind,
                "channel_id": room,
                "author": {"id": "500", "bot": False},
                "content": content,
                "timestamp": (at + timedelta(seconds=self._next)).isoformat(),
                "edited_timestamp": None,
                "mentions": [],
                "attachments": [{"filename": f} for f in files],
            }
        )
        return msg_id

    def read(self, room: str) -> list[httpx.Request]:
        return [r for r in self.requests if r.url.path == f"/api/v10/channels/{room}/messages"]

    def rooms_read(self) -> set[str]:
        return {r.url.path.split("/")[4] for r in self.requests if "/channels/" in r.url.path}

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path.removeprefix("/api/v10")
        if path in self.busy_once:
            wait = self.busy_once.pop(path)
            if room_hook := self.after_page.get("429"):
                room_hook()
            return httpx.Response(429, json={"retry_after": wait})
        if path == "/users/@me":
            return httpx.Response(200, json={"id": BOT})
        if path == f"/guilds/{GUILD}":
            roles = [{"id": GUILD, "permissions": str(READ)}, {"id": "30", "permissions": "0"}]
            return httpx.Response(200, json={"id": GUILD, "owner_id": "1", "roles": roles})
        if path == f"/guilds/{GUILD}/members/{BOT}":
            return httpx.Response(200, json={"roles": ["30"]})
        if path == f"/guilds/{GUILD}/channels":
            return httpx.Response(200, json=self.channels)
        if path == f"/guilds/{GUILD}/threads/active":
            return httpx.Response(200, json={"threads": self.threads})
        room = path.removeprefix("/channels/").removesuffix("/messages")
        if room in self.forbidden:
            return httpx.Response(403, json={"message": "Missing Access"})
        after = int(request.url.params["after"])
        limit = int(request.url.params["limit"])
        page = [m for m in self.messages.get(room, []) if int(m["id"]) > after][:limit]
        if hook := self.after_page.get(room):
            hook()
        return httpx.Response(200, json=list(reversed(page)))


def _server() -> FakeDiscord:
    fake = FakeDiscord(
        channels=[
            {"id": GENERAL, "type": 0, "name": "general"},
            {"id": NEWS, "type": 5, "name": "news"},
            {"id": VOICE, "type": 2, "name": "lounge"},
            {"id": FORUM, "type": 15, "name": "help"},
            {"id": CATEGORY, "type": 4, "name": "Team"},
            {"id": SECRET, "type": 0, "name": "board"},
        ],
        threads=[
            {"id": PUBLIC, "type": 11, "parent_id": GENERAL, "name": "launch"},
            {"id": PRIVATE, "type": 12, "parent_id": GENERAL, "name": "private"},
            {"id": FORUM_POST, "type": 11, "parent_id": FORUM, "name": "a question"},
            {"id": SECRET_THREAD, "type": 11, "parent_id": SECRET, "name": "pay"},
        ],
    )
    for n in range(150):  # two pages
        fake.say(GENERAL, f"general message {n}")
    fake.say(GENERAL, "", kind=7)  # someone joined: a notice, not a message
    fake.say(NEWS, "release notes")
    fake.say(PUBLIC, "launch is on")
    fake.say(PUBLIC, "launch moved", at=START + timedelta(hours=3))  # another window
    fake.say(PRIVATE, "never copied")
    fake.say(FORUM_POST, "how do I start")
    fake.say(SECRET, "never copied")
    fake.say(SECRET_THREAD, "never copied")
    return fake


# --- a store and the worker ---------------------------------------------------------------


def _run(step: Callable[[], Any]) -> Callable[[Connection], Any]:
    def inner(sync: Connection) -> Any:
        with Operations.context(MigrationContext.configure(sync)):
            return step()

    return inner


def _on_connect(engine: AsyncEngine, statement: str) -> None:
    """Run `statement` on each new connection of `engine`."""

    def run(dbapi_connection: Any, _record: Any) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute(statement)
        cursor.close()

    event.listen(engine.sync_engine, "connect", run)


@dataclass
class World:
    schema: str
    roles: Any
    tenant_id: uuid.UUID
    url: str
    sessions: async_sessionmaker[AsyncSession]
    writer: AsyncEngine
    fake: FakeDiscord
    slept: list[float]
    connections: list[object]
    stop: asyncio.Event = field(default_factory=asyncio.Event)

    def reader(self, *, real_sleep: bool = False) -> DiscordReader:
        async def sleep(seconds: float) -> None:
            self.slept.append(seconds)

        return DiscordReader(
            "token",
            stop=self.stop,
            transport=httpx.MockTransport(self.fake.handle),
            sleep=None if real_sleep else sleep,
        )

    def worker(
        self, *, room_pages: int = 20, workspace_pages: int = 200, real_sleep: bool = False
    ) -> HistorySync:
        return HistorySync(
            self.sessions,
            self.writer,
            self.reader(real_sleep=real_sleep),
            stop=self.stop,
            room_pages=room_pages,
            workspace_pages=workspace_pages,
            schema=self.schema,
        )

    async def rows(self, sql: str) -> list[tuple[Any, ...]]:
        async with self.sessions() as s:
            return [tuple(r) for r in await s.execute(text(sql.format(s=self.schema)))]

    async def passes(self) -> dict[str, tuple[bool, str | None]]:
        """Per unit's room id: whether its last pass was complete, and its note."""
        return {
            unit.rsplit(":", 1)[1]: (done, note)
            for unit, done, note in await self.rows(
                "SELECT unit, complete_at IS NOT NULL, note FROM {s}.passes"
            )
        }

    async def switch(self, key: str, value: str) -> None:
        async with self.sessions.begin() as s:
            await set_feature_value(
                s,
                tenant_id=self.tenant_id,
                target=FeatureTarget("workspace"),
                key=key,
                value=value,
                set_by=None,
                surface="cli",
            )


@pytest_asyncio.fixture
async def world(db_committing_engine: AsyncEngine) -> AsyncIterator[World]:
    tag = uuid.uuid4().hex[:10]
    schema = f"h_{tag}"
    roles = STORE.Roles(*(f"h{tag}_{role}" for role in STORE.Roles._fields))
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with db_committing_engine.begin() as conn:
        for name in roles:
            login = "NOLOGIN" if name == roles.definer else "LOGIN CONNECTION LIMIT 5"
            await conn.execute(text(f'CREATE ROLE "{name}" {login} NOINHERIT'))
        await conn.run_sync(_run(lambda: STORE.install(schema, roles)))
        await conn.run_sync(_run(lambda: CHAT.install(schema, roles)))
    url = db_committing_engine.url.render_as_string(hide_password=False)
    writer = writer_engine(url)
    _on_connect(writer, f'SET ROLE "{roles.sync_writer}"')
    connections: list[object] = []

    def opened(dbapi_connection: object, _record: object) -> None:
        connections.append(dbapi_connection)

    event.listen(writer.sync_engine, "connect", opened)
    tenant_id: uuid.UUID | None = None
    try:
        async with sessions.begin() as s:
            # Its own id: the source's lock is per workspace id, across schemas.
            tenant_id = (await make_tenant(s, workspace_id=GUILD, id=uuid.uuid4())).id
        yield World(schema, roles, tenant_id, url, sessions, writer, _server(), [], connections)
    finally:
        await writer.dispose()
        if tenant_id is not None:
            async with sessions.begin() as s:
                await delete_tenant(s, tenant_id=tenant_id)
        async with db_committing_engine.begin() as conn:
            await conn.execute(text(f"DROP SCHEMA {schema} CASCADE"))
            for name in roles:
                await conn.execute(text(f'DROP OWNED BY "{name}"'))
                await conn.execute(text(f'DROP ROLE "{name}"'))


def _quiet(_level: str) -> None:
    """The process's log setup, left out so `capture_logs` sees its events."""


async def _nothing_copied(world: World) -> None:
    assert world.fake.requests == []
    assert world.connections == [], "no writer connection was opened"
    for table in ("passes", "messages", "parts"):
        assert await world.rows(f"SELECT 1 FROM {{s}}.{table}") == [], table


# --- which workspaces ---------------------------------------------------------------------


async def test_with_both_switches_off_nothing_is_read_or_written(world: World) -> None:
    await world.switch("spaces", "off")
    await world.worker().pass_once()
    await _nothing_copied(world)


async def test_a_switch_that_cannot_be_read_copies_nothing_for_that_workspace(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    await world.switch("spaces", "on")

    async def unreadable(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("the switch store is down")

    monkeypatch.setattr(snapshot, "feature_in", unreadable)
    await world.worker().pass_once()
    await _nothing_copied(world)


async def test_another_writer_holding_the_lock_skips_the_workspace(
    world: World, db_committing_engine: AsyncEngine
) -> None:
    await world.switch("spaces", "shadow")
    async with db_committing_engine.connect() as other:
        await other.execute(
            text(f"SELECT pg_advisory_lock({world.schema}.lock_key(:t, 'discord'))"),
            {"t": world.tenant_id},
        )
        await other.commit()
        with capture_logs() as logs:
            await world.worker().pass_once()
        await other.execute(
            text(f"SELECT pg_advisory_unlock({world.schema}.lock_key(:t, 'discord'))"),
            {"t": world.tenant_id},
        )
        await other.commit()
    assert "history_sync.busy" in [e["event"] for e in logs]
    assert world.fake.requests == []
    assert await world.rows("SELECT 1 FROM {s}.passes") == []


# --- what a pass copies -------------------------------------------------------------------


@pytest.mark.parametrize(("key", "value"), [("spaces", "shadow"), ("history_search", "on")])
async def test_a_pass_copies_every_room_the_workspace_keeps(
    world: World, key: str, value: str
) -> None:
    """Text and announcement rooms with their active public threads, forum posts under
    their forum; never a private thread, a room left out of the copy, or a notice."""
    await world.switch(key, value)
    async with world.sessions.begin() as s:
        await set_access_policy(
            s, tenant_id=world.tenant_id, policy=TenantAccessPolicy(excluded_room_ids=(SECRET,))
        )
    with capture_logs() as logs:
        await world.worker().pass_once()
    done = next(e for e in logs if e["event"] == "history_sync.pass_done")
    assert (done["messages"], done["finished"]) == (154, True)

    assert world.fake.rooms_read() == {GENERAL, NEWS, PUBLIC, FORUM_POST}
    assert len(world.fake.read(GENERAL)) == 2, "two pages, and the short second one ends it"
    units = dict(await world.rows("SELECT unit, count(*) FROM {s}.messages GROUP BY unit"))
    assert units == {ROOM + GENERAL: 152, ROOM + NEWS: 1, ROOM + FORUM: 1}
    assert await world.passes() == dict.fromkeys((GENERAL, NEWS, FORUM), (True, None))
    cursor = json.loads(
        (await world.rows(f"SELECT cursor FROM {{s}}.passes WHERE unit = '{ROOM}{GENERAL}'"))[0][0]
    )
    assert set(cursor) == {GENERAL, PUBLIC}
    # Every window is built: the general room's messages and the thread's two windows.
    windows = await world.rows(
        "SELECT title, text, version = need FROM {s}.parts ORDER BY at, title"
    )
    assert all(built for _, _, built in windows)
    assert [(t, x) for t, x, _ in windows if t == "launch in #general"] == [
        ("launch in #general", "launch is on"),
        ("launch in #general", "launch moved"),
    ]

    # The next pass reads each room only past where this one stopped.
    world.fake.say(GENERAL, "one more")
    world.fake.requests.clear()
    await world.worker().pass_once()
    assert [r.url.params["after"] for r in world.fake.read(GENERAL)] == [cursor[GENERAL]]
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(155,)]


async def test_rooms_the_bot_cannot_read_leave_their_pass_incomplete(world: World) -> None:
    """A room it may not read the history of is never asked for (Discord would answer with
    no messages, as for an empty room); a room that refuses it is recorded the same way."""
    await world.switch("history_search", "shadow")
    general = world.fake.channels[0]
    general["permission_overwrites"] = [
        {"id": GUILD, "type": 0, "allow": "0", "deny": str(1 << 16)}  # no Read Message History
    ]
    world.fake.forbidden.add(NEWS)
    await world.worker().pass_once()
    assert GENERAL not in world.fake.rooms_read() and PUBLIC not in world.fake.rooms_read()
    passes = await world.passes()
    assert passes[GENERAL] == (False, f"no permission to read the history of {GENERAL}")
    assert passes[NEWS] == (False, f"unreadable {NEWS}: 403")
    assert passes[FORUM] == (True, None)


# --- bounded and stoppable ----------------------------------------------------------------


def _no_board(world: World) -> None:
    """Without the room only the policy test leaves out, so every room is copied."""
    world.fake.channels = [c for c in world.fake.channels if c["id"] != SECRET]


async def test_a_budget_ends_a_pass_early_and_the_next_pass_goes_on(world: World) -> None:
    """One page per room and three per workspace: the first pass reads the general room's
    first page, its thread and the news room, and records the general room as incomplete;
    the next starts with the forum it did not reach, then finishes the general room."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    worker = world.worker(room_pages=1, workspace_pages=3)
    with capture_logs() as logs:
        await worker.pass_once()
    assert [e["finished"] for e in logs if e["event"] == "history_sync.pass_done"] == [False]
    assert world.fake.rooms_read() == {GENERAL, PUBLIC, NEWS}
    assert await world.passes() == {
        GENERAL: (False, f"more to copy in {GENERAL}"),
        NEWS: (True, None),
    }
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(103,)]

    world.fake.requests.clear()
    await worker.pass_once()
    assert [
        r.url.path.split("/")[4] for r in world.fake.requests if "/channels/" in r.url.path
    ] == [
        FORUM_POST,
        GENERAL,
        PUBLIC,
    ]
    assert world.fake.read(GENERAL)[0].url.params["after"] != "0", "from its cursor"
    assert await world.passes() == dict.fromkeys((GENERAL, NEWS, FORUM), (True, None))
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(154,)]


async def test_a_stop_between_pages_keeps_what_was_written_and_the_next_pass_resumes(
    world: World,
) -> None:
    await world.switch("spaces", "shadow")
    _no_board(world)
    world.fake.after_page[GENERAL] = world.stop.set  # told to stop while the first page loads
    await world.worker().pass_once()
    assert len(world.fake.read(GENERAL)) == 1
    assert await world.passes() == {GENERAL: (False, "stopped")}
    first = await world.rows("SELECT count(*) FROM {s}.messages")
    assert first == [(100,)], "the page read before the stop is kept"

    del world.fake.after_page[GENERAL]
    world.stop.clear()
    world.fake.requests.clear()
    await world.worker().pass_once()
    assert world.fake.read(GENERAL)[0].url.params["after"] == str(1100), "from the cursor"
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(154,)]
    assert (await world.passes())[GENERAL] == (True, None)


async def test_a_stop_ends_a_rate_limit_wait_at_once(world: World) -> None:
    """Discord asks for a minute's wait; the stop that comes meanwhile ends it, with the
    real wait, and the room's pass is recorded as stopped."""
    await world.switch("spaces", "shadow")
    world.fake.busy_once[f"/channels/{GENERAL}/messages"] = 60.0
    world.fake.after_page["429"] = world.stop.set
    await asyncio.wait_for(world.worker(real_sleep=True).pass_once(), timeout=10)
    assert await world.passes() == {GENERAL: (False, "stopped")}


# --- the process --------------------------------------------------------------------------


async def test_a_configured_worker_starts_copies_and_stops(
    world: World, db_schema: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Through `run()` with both logins and a bot token: the real engines are built (into
    this test's schemas and roles), one pass copies, and the process ends on stop."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    real_build, real_writer = worker_main.build_engine, worker_main.writer_engine
    built: list[AsyncEngine] = []

    def build_engine(url: str, **kwargs: Any) -> AsyncEngine:
        engine = real_build(url, **kwargs)

        def in_test_schema(dbapi_connection: Any, _record: Any, _proxy: Any) -> None:
            cursor = dbapi_connection.cursor()  # a pooled connection is reset when returned
            cursor.execute(f'SET search_path TO "{db_schema}", public')
            cursor.close()

        event.listen(engine.sync_engine, "checkout", in_test_schema)
        built.append(engine)
        return engine

    def writer(url: str) -> AsyncEngine:
        engine = real_writer(url)
        _on_connect(engine, f'SET ROLE "{world.roles.sync_writer}"')
        built.append(engine)
        return engine

    class OnePass(HistorySync):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, schema=world.schema, **kwargs)

        async def pass_once(self) -> None:
            await super().pass_once()
            self._stop.set()

    def reader(token: str, *, stop: asyncio.Event) -> DiscordReader:
        assert token == "bot-token"
        return DiscordReader(token, stop=stop, transport=httpx.MockTransport(world.fake.handle))

    monkeypatch.setattr(worker_main, "build_engine", build_engine)
    monkeypatch.setattr(worker_main, "writer_engine", writer)
    monkeypatch.setattr(worker_main, "HistorySync", OnePass)
    monkeypatch.setattr(worker_main, "DiscordReader", reader)
    monkeypatch.setattr(worker_main, "configure_logging", _quiet)
    stop = asyncio.Event()
    settings = Settings(
        database=DatabaseSettings(url=world.url),  # pyright: ignore[reportArgumentType]
        history_sync=HistorySyncSettings(database_url=SecretStr(world.url), health_port=0),
        discord=DiscordSettings(bot_token=SecretStr("bot-token")),
        observability=ObservabilitySettings(health_interval_s=0),
    )
    with capture_logs() as logs:
        code = await asyncio.wait_for(worker_main.run(settings=settings, stop=stop), timeout=30)
    assert code == 0
    events = [e["event"] for e in logs]
    assert "runtime.started" in events and "history_sync.pass_done" in events
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(154,)]
    assert len(built) == 2


async def test_a_failed_write_logs_no_message_text_or_file_name(
    world: World, capsys: pytest.CaptureFixture[str]
) -> None:
    """Postgres refuses a text with a NUL byte; the error goes through the production log
    chain without the values the statement carried."""
    await world.switch("spaces", "shadow")
    world.fake.messages[NEWS].clear()
    world.fake.say(NEWS, "the merger plan\x00", files=("salary-review.xlsx",))
    configure_log_level("INFO")
    try:
        await world.worker().pass_once()
    finally:
        structlog.reset_defaults()
        structlog.contextvars.clear_contextvars()
    out = capsys.readouterr().out
    assert "history_sync.pass_failed" in out
    assert "merger plan" not in out and "salary-review" not in out


async def test_the_worker_login_can_only_run_the_store_functions(world: World) -> None:
    async with world.writer.connect() as conn:
        with pytest.raises(DBAPIError, match="permission denied"):
            await conn.execute(text(f"SELECT count(*) FROM {world.schema}.messages"))


async def test_without_its_login_the_worker_says_so_once_and_waits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(worker_main, "configure_logging", _quiet)
    settings = Settings(
        database=DatabaseSettings(url="postgresql+asyncpg://u:p@127.0.0.1:1/d"),  # pyright: ignore[reportArgumentType]
        history_sync=HistorySyncSettings(health_port=0),
    )
    stop = asyncio.Event()
    stop.set()
    with capture_logs() as logs:
        assert await worker_main.run(settings=settings, stop=stop) == 0
    events = [e["event"] for e in logs]
    assert events.count("history_sync.off") == 1
    assert "runtime.started" in events


def test_the_worker_login_url_is_a_postgres_url_and_never_shown() -> None:
    url = "postgresql+asyncpg://sync_writer:hunter2@db/daimon"
    assert "hunter2" not in repr(HistorySyncSettings(database_url=SecretStr(url)))
    with pytest.raises(ValueError, match="postgresql") as err:
        HistorySyncSettings(database_url=SecretStr("mysql://sync_writer:hunter2@db/x"))
    assert "hunter2" not in str(err.value)
