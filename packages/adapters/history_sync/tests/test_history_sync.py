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
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import httpx
import pytest
import pytest_asyncio
import structlog
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.adapters.history_sync import discord_source
from daimon.adapters.history_sync import main as worker_main
from daimon.adapters.history_sync.company_page import CompanyPage
from daimon.adapters.history_sync.discord_source import (
    READ,
    DiscordReader,
    ReadFailed,
    snowflake_at,
)
from daimon.adapters.history_sync.drive_api import DriveApi
from daimon.adapters.history_sync.recorder import Recorders
from daimon.adapters.history_sync.store import ChatMessage, Writer, writer_engine
from daimon.adapters.history_sync.worker import DriveAccessRead, HistorySync, PageKeyRead
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import (
    DatabaseSettings,
    DiscordSettings,
    HistorySyncSettings,
    ObservabilitySettings,
    Settings,
)
from daimon.core.features import snapshot
from daimon.core.history_copy import company_page_key, drive_access
from daimon.core.history_meaning import MODEL, URL, Embedder
from daimon.core.logging_setup import configure_log_level
from daimon.core.stores import history as history_store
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
UPKEEP = load_migration("history_chat_upkeep")
SEARCH = load_migration("history_search")
MEANING = load_migration("history_meaning_reads")
MEETINGS = load_migration("history_meetings")
POSTS = load_migration("history_company_posts")
DRIVE = load_migration("history_drive_copy")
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
    a page of messages after or before an id, newest first, and each room's newest message
    id. `after_page` runs after a room's page is served, as something that happens
    meanwhile, and `after_list` after the server's rooms are listed; `failures` answers a
    path with these statuses or responses (or raises these errors) first. `gone` rooms answer
    404 "unknown channel", `forbidden` ones 403 "missing access", `refused` ones a bare 403
    with no code; `hidden` rooms answer every read of messages with none, as Discord does
    without the permission to read history; `removed` is the bot taken out of the server."""

    channels: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    threads: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    archived: dict[str, list[dict[str, Any]]] = field(
        default_factory=dict[str, list[dict[str, Any]]]
    )
    messages: dict[str, list[dict[str, Any]]] = field(
        default_factory=dict[str, list[dict[str, Any]]]
    )
    forbidden: set[str] = field(default_factory=set[str])
    refused: set[str] = field(default_factory=set[str])
    hidden: set[str] = field(default_factory=set[str])
    gone: set[str] = field(default_factory=set[str])
    removed: bool = False
    busy_once: dict[str, float] = field(default_factory=dict[str, float])
    failures: dict[str, list[int | Exception | httpx.Response]] = field(
        default_factory=dict[str, list[int | Exception | httpx.Response]]
    )
    after_page: dict[str, Callable[[], None]] = field(default_factory=dict[str, Callable[[], None]])
    after_list: Callable[[], None] | None = None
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
        author: str = "500",
    ) -> str:
        self._next += 1
        sent = at + timedelta(seconds=self._next)
        msg_id = str(snowflake_at(sent) + self._next)
        self.messages.setdefault(room, []).append(
            {
                "id": msg_id,
                "type": kind,
                "channel_id": room,
                "author": {"id": author, "bot": False},
                "content": content,
                "timestamp": sent.isoformat(),
                "edited_timestamp": None,
                "mentions": [],
                "attachments": [{"filename": f} for f in files],
            }
        )
        return msg_id

    def edit(self, room: str, msg_id: str, content: str) -> None:
        found = next(m for m in self.messages[room] if m["id"] == msg_id)
        found["content"] = content
        found["edited_timestamp"] = (START + timedelta(days=1)).isoformat()

    def delete(self, room: str, msg_id: str) -> None:
        self.messages[room] = [m for m in self.messages[room] if m["id"] != msg_id]

    def ids(self, room: str) -> list[str]:
        return [m["id"] for m in self.messages.get(room, [])]

    def read(self, room: str) -> list[httpx.Request]:
        return [r for r in self.requests if r.url.path == f"/api/v10/channels/{room}/messages"]

    def rooms_read(self) -> set[str]:
        return {r.url.path.split("/")[4] for r in self.requests if r.url.path.endswith("/messages")}

    def listed(self) -> list[str]:
        """The rooms whose archived threads were asked for, in order."""
        return [r.url.path.split("/")[4] for r in self.requests if "/archived/" in r.url.path]

    def _with_last(self, c: dict[str, Any]) -> dict[str, Any]:
        ids = self.ids(str(c["id"]))
        return {**c, "last_message_id": ids[-1] if ids else None}

    def _archived_page(self, room: str, params: httpx.QueryParams) -> httpx.Response:
        threads = sorted(
            self.archived.get(room, []),
            key=lambda t: t["thread_metadata"]["archive_timestamp"],
            reverse=True,
        )
        if "before" in params:
            threads = [
                t for t in threads if t["thread_metadata"]["archive_timestamp"] < params["before"]
            ]
        limit = int(params["limit"])
        page = [self._with_last(t) for t in threads[:limit]]
        return httpx.Response(200, json={"threads": page, "has_more": len(threads) > limit})

    def _messages(self, room: str, params: httpx.QueryParams) -> httpx.Response:
        if room in self.hidden:
            return httpx.Response(200, json=[])
        found = sorted(self.messages.get(room, []), key=lambda m: int(m["id"]))
        limit = int(params["limit"])
        if "after" in params:
            page = [m for m in found if int(m["id"]) > int(params["after"])][:limit]
        else:
            if "before" in params:
                found = [m for m in found if int(m["id"]) < int(params["before"])]
            page = found[-limit:]
        if hook := self.after_page.get(room):
            hook()
        return httpx.Response(200, json=[dict(m) for m in reversed(page)])

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path.removeprefix("/api/v10")
        if self.failures.get(path):
            failure = self.failures[path].pop(0)
            if isinstance(failure, Exception):
                raise failure
            if isinstance(failure, httpx.Response):
                return failure
            return httpx.Response(failure, json={"message": "Server Error"})
        if path in self.busy_once:
            wait = self.busy_once.pop(path)
            if room_hook := self.after_page.get("429"):
                room_hook()
            return httpx.Response(429, json={"retry_after": wait})
        if path == "/users/@me":
            return httpx.Response(200, json={"id": BOT})
        if self.removed and path.startswith(f"/guilds/{GUILD}"):
            return _missing_access()
        if path == f"/guilds/{GUILD}":
            roles = [{"id": GUILD, "permissions": str(READ)}, {"id": "30", "permissions": "0"}]
            return httpx.Response(200, json={"id": GUILD, "owner_id": "1", "roles": roles})
        if path == f"/guilds/{GUILD}/members/{BOT}":
            return httpx.Response(200, json={"roles": ["30"]})
        if path == f"/guilds/{GUILD}/channels":
            listed = httpx.Response(200, json=[self._with_last(c) for c in self.channels])
            if self.after_list is not None:
                self.after_list()
            return listed
        if path == f"/guilds/{GUILD}/threads/active":
            return httpx.Response(200, json={"threads": [self._with_last(t) for t in self.threads]})
        room = path.split("/")[2]
        if room in self.gone:
            return httpx.Response(404, json={"message": "Unknown Channel", "code": 10003})
        if room in self.forbidden:
            return _missing_access()
        if room in self.refused:
            return httpx.Response(403, json={"message": "Forbidden"})
        if path.endswith("/threads/archived/public"):
            return self._archived_page(room, request.url.params)
        if path.endswith("/messages"):
            return self._messages(room, request.url.params)
        everything = [
            *self.channels,
            *self.threads,
            *(t for threads in self.archived.values() for t in threads),
        ]
        found = next(c for c in everything if str(c["id"]) == room)
        return httpx.Response(200, json={"guild_id": GUILD, **self._with_last(found)})


def _missing_access() -> httpx.Response:
    return httpx.Response(403, json={"message": "Missing Access", "code": 50001})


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
        if real_sleep:
            return DiscordReader(
                "token", stop=self.stop, transport=httpx.MockTransport(self.fake.handle)
            )
        clock = [0.0]

        async def sleep(seconds: float) -> None:
            self.slept.append(seconds)
            clock[0] += seconds

        return DiscordReader(
            "token",
            stop=self.stop,
            transport=httpx.MockTransport(self.fake.handle),
            sleep=sleep,
            clock=lambda: clock[0],
        )

    def worker(
        self,
        *,
        room_pages: int = 20,
        workspace_pages: int = 200,
        recheck_pages: int = 0,
        sweep_pages: int = 0,
        at: datetime | None = None,
        real_sleep: bool = False,
        embedder: Embedder | None = None,
        embed_batch: int = 100,
        embed_cap: int = 0,
        embed_seconds: float = 30.0,
        recorder: Recorders | None = None,
        company_page: CompanyPage | None = None,
        page_key: PageKeyRead | None = None,
        drive: DriveApi | None = None,
        reader: DriveAccessRead | None = None,
    ) -> HistorySync:
        """The worker; by default it reads nothing again for edits and deletions, and its
        clock is now (`at` sets it)."""
        when = at

        def clock() -> datetime:
            return when if when is not None else datetime.now(UTC)

        return HistorySync(
            self.sessions,
            self.writer,
            self.reader(real_sleep=real_sleep),
            stop=self.stop,
            room_pages=room_pages,
            workspace_pages=workspace_pages,
            recheck_pages=recheck_pages,
            sweep_pages=sweep_pages,
            embedder=embedder,
            embed_batch=embed_batch,
            embed_cap=embed_cap,
            embed_seconds=embed_seconds,
            recorder=recorder,
            company_page=company_page,
            page_key=page_key or company_page_key,
            drive=drive,
            reader=reader or drive_access,
            schema=self.schema,
            clock=clock,
        )

    async def rows(self, sql: str) -> list[tuple[Any, ...]]:
        async with self.sessions() as s:
            return [tuple(r) for r in await s.execute(text(sql.format(s=self.schema)))]

    async def texts(self, room: str) -> list[str]:
        """The stored text of a room's messages, deleted ones as empty."""
        return [
            t
            for (t,) in await self.rows(
                f"SELECT text FROM {{s}}.messages WHERE room = '{ROOM}{room}' ORDER BY sent_at"
            )
        ]

    async def windows(self) -> str:
        """Every search window's text, as one string."""
        return " | ".join(t for (t,) in await self.rows("SELECT text FROM {s}.parts"))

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
    async with built_world(db_committing_engine) as found:
        yield found


@asynccontextmanager
async def built_world(engine: AsyncEngine, *, migrator: str | None = None) -> AsyncIterator[World]:
    """A store of its own, at the latest history migration, and a workspace. With `migrator`,
    the store is built by that login, as a managed database's restricted migrating login
    builds it: it may create the schema and SET ROLE to the store's owner, nothing more."""
    tag = uuid.uuid4().hex[:10]
    schema = f"h_{tag}"
    roles = STORE.Roles(*(f"h{tag}_{role}" for role in STORE.Roles._fields))
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        for name in roles:
            login = "NOLOGIN" if name == roles.definer else "LOGIN CONNECTION LIMIT 5"
            await conn.execute(text(f'CREATE ROLE "{name}" {login} NOINHERIT'))
        if migrator is not None:
            database = await conn.scalar(text("SELECT current_database()"))
            tenants = await conn.scalar(text("SELECT current_schema()"))
            for sql in (
                f'CREATE ROLE "{migrator}" LOGIN NOSUPERUSER NOINHERIT',
                f'GRANT CREATE ON DATABASE "{database}" TO "{migrator}"',
                f'GRANT USAGE ON SCHEMA "{tenants}" TO "{migrator}"',
                f'GRANT REFERENCES ON "{tenants}".tenants TO "{migrator}"',
                f'GRANT "{roles.definer}" TO "{migrator}" WITH SET TRUE, INHERIT FALSE, ADMIN FALSE',
                f'SET ROLE "{migrator}"',
            ):
                await conn.execute(text(sql))
        for migration in (STORE, CHAT, UPKEEP, SEARCH, MEANING, MEETINGS, POSTS, DRIVE):
            await conn.run_sync(_run(lambda m=migration: m.install(schema, roles)))
        if migrator is not None:
            await conn.execute(text("RESET ROLE"))
    url = engine.url.render_as_string(hide_password=False)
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
        async with engine.begin() as conn:
            await conn.execute(text(f"DROP SCHEMA {schema} CASCADE"))
            for name in (*roles, *(() if migrator is None else (migrator,))):
                await conn.execute(text(f'DROP OWNED BY "{name}"'))
                await conn.execute(text(f'DROP ROLE "{name}"'))


def _as_is(value: str) -> str:
    return value


def _quiet(_level: str) -> None:
    """The process's log setup, left out so `capture_logs` sees its events."""


async def _nothing_copied(world: World) -> None:
    assert world.fake.requests == []
    assert world.connections == [], "no writer connection was opened"
    for table in ("passes", "messages", "parts"):
        assert await world.rows(f"SELECT 1 FROM {{s}}.{table}") == [], table


# --- which workspaces ---------------------------------------------------------------------


async def test_with_both_switches_off_nothing_is_read_or_written(world: World) -> None:
    """Nothing is copied. A worker's first pass opens the copy once each for meetings, posts
    and Drive, to see that nothing is left to remove, and writes nothing; later passes open
    nothing."""
    await world.switch("spaces", "off")
    worker = world.worker()
    await worker.pass_once()
    assert len(world.connections) == 3, "the meetings, posts and Drive cleanups' one look each"
    world.connections.clear()
    await worker.pass_once()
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
    assert set(cursor["read"]) == {GENERAL, PUBLIC}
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
    assert [r.url.params["after"] for r in world.fake.read(GENERAL)] == [cursor["read"][GENERAL]]
    assert world.fake.rooms_read() == {GENERAL}, "Discord names nothing new in the others"
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(155,)]


DENY_HISTORY = [{"id": GUILD, "type": 0, "allow": "0", "deny": str(1 << 16)}]


async def _by_unit(world: World, table: str = "messages") -> dict[str, int]:
    rows = await world.rows(f"SELECT unit, count(*) FROM {{s}}.{table} GROUP BY unit")
    return {unit.rsplit(":", 1)[1]: n for unit, n in rows}


async def _marks(world: World) -> dict[str, tuple[bool, bool, bool]]:
    """Per unit's room id: no access, gone, and its state forgotten."""
    rows = await world.rows(
        "SELECT unit, no_access_since IS NOT NULL, gone_at IS NOT NULL, cursor IS NULL"
        " FROM {s}.passes"
    )
    return {unit.rsplit(":", 1)[1]: (a, g, c) for unit, a, g, c in rows}


async def test_a_room_the_bot_can_no_longer_read_is_hidden_then_removed_then_copied_again(
    world: World,
) -> None:
    """A room it may not read the history of is never asked for (Discord would answer with
    no messages, as for an empty room); a room that refuses it is treated the same. The
    first pass to see it hides the room and keeps its copy; the next, seeing the same,
    removes the copy, threads included; once readable it is copied again from the start
    and the mark goes when that copy reaches the end."""
    await world.switch("history_search", "shadow")
    _no_board(world)
    worker = world.worker()
    await worker.pass_once()
    assert await _by_unit(world) == {GENERAL: 152, NEWS: 1, FORUM: 1}

    general = world.fake.channels[0]
    general["permission_overwrites"] = DENY_HISTORY
    world.fake.forbidden.add(NEWS)
    world.fake.say(NEWS, "more news")  # so the news room is asked, and refuses
    world.fake.say(GENERAL, "said while the bot could not read")
    world.fake.requests.clear()
    await worker.pass_once()
    assert GENERAL not in world.fake.rooms_read() and PUBLIC not in world.fake.rooms_read()
    assert await _by_unit(world) == {GENERAL: 152, NEWS: 1, FORUM: 1}, "hidden, still kept"
    hidden = {GENERAL: (True, False, False), NEWS: (True, False, False)}
    assert await _marks(world) == {**hidden, FORUM: (False, False, False)}
    assert await world.passes() == {
        GENERAL: (False, f"no permission to read the history of {GENERAL}"),
        NEWS: (False, f"unreadable {NEWS}: 403"),
        FORUM: (True, None),
    }

    await worker.pass_once()  # the same again: confirmed
    assert await _by_unit(world) == {FORUM: 1}
    assert await _by_unit(world, "parts") == {FORUM: 1}, "nothing of theirs is left"
    assert await _marks(world) == {
        GENERAL: (True, False, True),
        NEWS: (True, False, True),
        FORUM: (False, False, False),
    }

    del general["permission_overwrites"]
    world.fake.forbidden.clear()
    world.fake.requests.clear()
    await worker.pass_once()
    assert world.fake.read(GENERAL)[0].url.params["after"] == "0", "read again whole"
    assert await _by_unit(world) == {GENERAL: 153, NEWS: 2, FORUM: 1}
    assert await world.passes() == dict.fromkeys((GENERAL, NEWS, FORUM), (True, None))
    assert {room: marks[:2] for room, marks in (await _marks(world)).items()} == dict.fromkeys(
        (GENERAL, NEWS, FORUM), (False, False)
    )


async def test_a_room_that_reads_again_before_a_second_sign_keeps_its_copy(
    world: World,
) -> None:
    """A refusal hides the room; one that reads on the next pass shows its copy again, read
    on from where it was. A bare 403 with no Discord code never confirms a loss: the room
    stays hidden and kept until it reads. The same for a room Discord once says it does not
    know."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    worker = world.worker()
    await worker.pass_once()
    cursor = world.fake.ids(NEWS)[-1]
    world.fake.forbidden.add(NEWS)
    world.fake.say(NEWS, "more news")
    await worker.pass_once()
    assert (await _marks(world))[NEWS] == (True, False, False)
    world.fake.forbidden.clear()
    world.fake.refused.add(NEWS)
    await worker.pass_once()
    await worker.pass_once()
    assert (await _marks(world))[NEWS] == (True, False, False), "a bare 403 confirms nothing"
    assert await _by_unit(world) == {GENERAL: 152, NEWS: 1, FORUM: 1}

    world.fake.refused.clear()
    world.fake.requests.clear()
    await worker.pass_once()
    assert [r.url.params["after"] for r in world.fake.read(NEWS)] == [cursor], "read on"
    assert (await _marks(world))[NEWS] == (False, False, False)
    assert await _by_unit(world) == {GENERAL: 152, NEWS: 2, FORUM: 1}
    assert (await world.passes())[NEWS] == (True, None)

    # A room that answers "unknown" once is marked gone, which takes no new message; when it
    # reads again the mark goes before its next page lands.
    world.fake.gone.add(NEWS)
    world.fake.say(NEWS, "still here")
    await worker.pass_once()
    assert (await _marks(world))[NEWS] == (False, True, False)
    world.fake.gone.clear()
    await worker.pass_once()
    assert (await _marks(world))[NEWS] == (False, False, False)
    assert "still here" in await world.texts(NEWS)


async def test_a_room_that_is_gone_is_hidden_then_removed_and_a_left_out_one_goes_at_once(
    world: World,
) -> None:
    """A room gone from the server is hidden at once and removed when the next pass finds it
    gone again, then marked so nothing is copied to it again. A room the access policy now
    leaves out goes in the same pass, without asking Discord about it."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    worker = world.worker()
    await worker.pass_once()
    world.fake.channels = [c for c in world.fake.channels if c["id"] != FORUM]
    world.fake.gone.add(FORUM)
    async with world.sessions.begin() as s:
        await set_access_policy(
            s, tenant_id=world.tenant_id, policy=TenantAccessPolicy(excluded_room_ids=(NEWS,))
        )
    world.fake.requests.clear()
    with capture_logs() as logs:
        await worker.pass_once()
    assert not [r for r in world.fake.requests if f"/channels/{NEWS}" in r.url.path]
    assert await _by_unit(world) == {GENERAL: 152, FORUM: 1}
    assert await _marks(world) == {GENERAL: (False, False, False), FORUM: (False, True, False)}
    assert [e["why"] for e in logs if e["event"] == "history_sync.room_removed"] == ["left_out"]

    with capture_logs() as logs:
        await worker.pass_once()
    assert await _by_unit(world) == {GENERAL: 152}
    assert await _by_unit(world, "parts") == {GENERAL: 3}
    assert await _marks(world) == {GENERAL: (False, False, False), FORUM: (False, True, True)}
    removed = [e for e in logs if e["event"] == "history_sync.room_removed"]
    assert [(e["why"], e["evidence"]) for e in removed] == [("gone", "10003")]


async def test_a_left_out_room_goes_while_discord_is_down(world: World) -> None:
    await world.switch("spaces", "shadow")
    _no_board(world)
    await world.worker().pass_once()
    async with world.sessions.begin() as s:
        await set_access_policy(
            s, tenant_id=world.tenant_id, policy=TenantAccessPolicy(excluded_room_ids=(NEWS,))
        )
    world.fake.failures[f"/guilds/{GUILD}"] = [503, 503, 503]
    with capture_logs() as logs:
        await world.worker().pass_once()
    done = next(e for e in logs if e["event"] == "history_sync.pass_done")
    assert (done["finished"], done["removed"]) == (False, 1)
    assert "did not list the server" in done["failed"]
    assert await _by_unit(world) == {GENERAL: 152, FORUM: 1}


async def test_rooms_gone_are_asked_about_within_the_budget_and_the_rest_next_pass(
    world: World,
) -> None:
    await world.switch("spaces", "shadow")
    _no_board(world)
    extra = [str(n) for n in range(40, 46)]
    for room in extra:
        world.fake.channels.append({"id": room, "type": 0, "name": f"room {room}"})
        world.fake.say(room, f"in {room}")
    await world.worker().pass_once()
    world.fake.channels = [c for c in world.fake.channels if c["id"] not in extra]
    world.fake.gone.update(extra)
    worker = world.worker(workspace_pages=3)

    def asked() -> list[str]:
        paths = [r.url.path.removeprefix("/api/v10") for r in world.fake.requests]
        return [p.split("/")[2] for p in paths if p.split("/")[1:2] == ["channels"]]

    rounds: list[tuple[list[str], set[str], set[str]]] = []
    for _ in range(4):
        world.fake.requests.clear()
        await worker.pass_once()
        marks = await _marks(world)
        hidden = {r for r in extra if marks.get(r, (False, False, False))[1:] == (True, False)}
        rounds.append((asked(), hidden, set(await _by_unit(world)) & set(extra)))
    assert rounds == [
        (extra[:3], set(extra[:3]), set(extra)),
        (extra[:3], set(), set(extra[3:])),
        (extra[3:], set(extra[3:]), set(extra[3:])),
        (extra[3:], set(), set()),
    ]
    world.stop.set()
    world.fake.requests.clear()
    await worker.pass_once()
    assert world.fake.requests == [], "told to stop: nothing is asked"


async def test_a_bot_removed_from_the_server_is_hidden_then_removed(world: World) -> None:
    """The server and the bot's own membership both say it is out: every room is hidden and
    the pass ends; the next pass that finds the same removes them all."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    worker = world.worker()
    await worker.pass_once()
    world.fake.removed = True
    with capture_logs() as logs:
        await worker.pass_once()
    done = next(e for e in logs if e["event"] == "history_sync.pass_done")
    assert done["failed"] == "the bot is not in the server"
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(154,)]
    assert await _marks(world) == dict.fromkeys((GENERAL, NEWS, FORUM), (True, False, False))
    with capture_logs() as logs:
        await worker.pass_once()
    assert "history_sync.server_unreadable" in [e["event"] for e in logs]
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(0,)]
    assert await world.rows("SELECT count(*) FROM {s}.parts") == [(0,)]
    assert await _marks(world) == dict.fromkeys((GENERAL, NEWS, FORUM), (True, False, True))


async def test_a_refusal_while_the_server_is_listed_removes_nothing(world: World) -> None:
    """A 403 from any one of the reads that list the server ends that pass, with nothing
    hidden or removed: the bot is out only when the server and its membership both say so.
    A Discord incident (server errors, then refusals, then all well) removes nothing."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    worker = world.worker()
    await worker.pass_once()
    listing = [
        f"/guilds/{GUILD}",
        f"/guilds/{GUILD}/members/{BOT}",
        f"/guilds/{GUILD}/channels",
        f"/guilds/{GUILD}/threads/active",
    ]
    for path in listing:
        world.fake.failures[path] = [_missing_access()]
        with capture_logs() as logs:
            await worker.pass_once()
        done = next(e for e in logs if e["event"] == "history_sync.pass_done")
        assert done["failed"] and not done["finished"], path
        assert await world.rows("SELECT count(*) FROM {s}.messages") == [(154,)], path
        assert set((await _marks(world)).values()) == {(False, False, False)}, path

    world.fake.failures[f"/guilds/{GUILD}"] = [503, 503, 503]
    await worker.pass_once()
    world.fake.removed = True
    await worker.pass_once()
    assert set((await _marks(world)).values()) == {(True, False, False)}, "hidden"
    world.fake.removed = False
    await worker.pass_once()
    assert set((await _marks(world)).values()) == {(False, False, False)}
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(154,)]
    assert await world.passes() == dict.fromkeys((GENERAL, NEWS, FORUM), (True, None))


# --- edits, deletions and archived threads --------------------------------------------------


async def _ids(world: World, room: str) -> set[str]:
    sql = f"SELECT id FROM {{s}}.messages WHERE room = '{ROOM}{room}'"
    return {i for (i,) in await world.rows(sql)}


async def test_a_recent_edit_or_deletion_is_seen_in_the_next_pass(world: World) -> None:
    """The last day is read again, newest first: an edit lands in place, and a message
    Discord no longer returns is removed, its words gone from search at once. If Discord
    returns it again, it is stored again."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    worker = world.worker(recheck_pages=5, at=START + timedelta(hours=12))
    await worker.pass_once()
    # Each page read whole is recorded with when it was asked for, so search shows these
    # messages without asking Discord again for as long as its bound allows.
    unread = (
        "SELECT count(*) FROM {s}.messages m WHERE NOT EXISTS (SELECT 1 FROM {s}.seen r"
        " WHERE r.room = m.room AND m.id::numeric > r.after"
        " AND (r.through IS NULL OR m.id::numeric <= r.through))"
    )
    assert await world.rows(unread) == [(0,)]
    assert await world.rows("SELECT DISTINCT at FROM {s}.seen") == [(START + timedelta(hours=12),)]
    general, launch = world.fake.ids(GENERAL), world.fake.ids(PUBLIC)[0]
    world.fake.edit(GENERAL, general[149], "the fixed plan")
    kept = world.fake.messages[GENERAL][119]
    world.fake.delete(GENERAL, general[119])
    world.fake.delete(PUBLIC, launch)
    world.fake.requests.clear()
    await worker.pass_once()

    assert general[119] not in await _ids(world, GENERAL)
    assert "the fixed plan" in await world.texts(GENERAL)
    assert await world.texts(PUBLIC) == ["launch moved"]
    windows = await world.windows()
    assert "the fixed plan" in windows and "general message 148" in windows
    assert "general message 119" not in windows and "launch is on" not in windows
    rechecks = [r.url.params.get("before") for r in world.fake.read(GENERAL)]
    assert len(rechecks) == 2 and rechecks[0] is None, "newest first, then the page before"

    world.fake.messages[GENERAL].append(kept)  # Discord had only left it out
    await worker.pass_once()
    assert general[119] in await _ids(world, GENERAL)
    assert "general message 119" in await world.windows()


async def test_a_re_read_of_the_last_day_goes_on_where_it_stopped(world: World) -> None:
    """One page a pass: the re-read goes on from the page it reached, the room's pass stays
    incomplete until it reaches the day's start, and then it starts from the newest."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    worker = world.worker(recheck_pages=1, at=START + timedelta(hours=12))
    general = world.fake.ids(GENERAL)
    befores: list[str | None] = []
    states: list[tuple[bool, str | None]] = []
    for _ in range(3):
        world.fake.requests.clear()
        await worker.pass_once()
        reads = world.fake.read(GENERAL)
        befores += [r.url.params.get("before") for r in reads if "after" not in r.url.params]
        states.append((await world.passes())[GENERAL])
    assert befores == [None, general[51], None]
    unfinished = f"more to read again in {GENERAL}"
    # Once complete, an unfinished re-read keeps the time of the last complete pass.
    assert states == [(False, unfinished), (True, None), (True, unfinished)]


async def test_an_empty_re_read_is_checked_against_the_room_s_permissions(world: World) -> None:
    """Discord answers a room whose history the bot lost the right to read with no
    messages. Its permissions are read again before that answer removes anything: lost,
    the room is hidden and kept; restored, it shows again with every message."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    worker = world.worker(recheck_pages=5, at=START + timedelta(hours=12))
    await worker.pass_once()
    general = world.fake.channels[0]

    def lose_history() -> None:  # after the pass read the permissions, before the re-read
        general["permission_overwrites"] = DENY_HISTORY
        world.fake.hidden.add(GENERAL)

    world.fake.after_list = lose_history
    await worker.pass_once()
    assert len(await _ids(world, GENERAL)) == 150, "nothing removed"
    assert (await _marks(world))[GENERAL] == (True, False, False)

    world.fake.after_list = None
    del general["permission_overwrites"]
    world.fake.hidden.clear()
    await worker.pass_once()
    assert len(await _ids(world, GENERAL)) == 150
    assert (await _marks(world))[GENERAL] == (False, False, False)
    assert await world.passes() == dict.fromkeys((GENERAL, NEWS, FORUM), (True, None))


async def test_the_rolling_reread_finds_an_older_change_within_its_round(world: World) -> None:
    """Older messages are read again a page a pass, one room after another."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    worker = world.worker(sweep_pages=1)  # the clock is now: no message is from the last day
    await worker.pass_once()
    general = world.fake.ids(GENERAL)
    world.fake.delete(GENERAL, general[5])
    world.fake.edit(GENERAL, general[120], "an old message, edited")
    world.fake.requests.clear()
    await worker.pass_once()
    assert [r.url.params["after"] for r in world.fake.read(GENERAL)] == ["0"]
    assert general[5] not in await _ids(world, GENERAL)
    assert (await world.texts(GENERAL))[119] == "general message 120"

    world.fake.requests.clear()
    await worker.pass_once()
    assert [r.url.params["after"] for r in world.fake.read(GENERAL)] == [general[100]]
    assert (await world.texts(GENERAL))[119] == "an old message, edited"
    assert "general message 5 " not in await world.windows() + " "


def _archived(
    thread_id: str, parent: str, name: str, *, days: int, kind: int = 11
) -> dict[str, Any]:
    return {
        "id": thread_id,
        "type": kind,
        "parent_id": parent,
        "name": name,
        "thread_metadata": {
            "archived": True,
            "archive_timestamp": (START + timedelta(days=days)).isoformat(),
        },
    }


async def test_archived_threads_are_copied_and_listed_again_only_for_what_is_new(
    world: World,
) -> None:
    """The first listing reads back to the start; later ones, at most hourly, stop at the
    newest thread already seen, and a thread whose last message was read is not read
    again. A thread that is gone goes when the rolling re-read finds it gone and the next
    pass finds the same."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    old_plan, old_private, solved, wrapped = "24", "25", "26", "27"
    world.fake.archived = {
        GENERAL: [
            _archived(old_plan, GENERAL, "old plan", days=1),
            _archived(old_private, GENERAL, "old private", days=1, kind=12),
        ],
        FORUM: [_archived(solved, FORUM, "solved", days=2)],
    }
    world.fake.say(old_plan, "the old plan")
    world.fake.say(old_private, "never copied")
    world.fake.say(solved, "it is solved")
    later = START + timedelta(days=10)
    worker = world.worker(at=later)
    await worker.pass_once()
    assert world.fake.listed() == [GENERAL, NEWS, FORUM]
    assert await world.texts(old_plan) == ["the old plan"]
    assert await world.texts(solved) == ["it is solved"]
    assert await world.texts(old_private) == []
    assert ("old plan in #general",) in await world.rows("SELECT title FROM {s}.parts")
    assert await world.passes() == dict.fromkeys((GENERAL, NEWS, FORUM), (True, None))

    world.fake.requests.clear()
    await worker.pass_once()
    assert world.fake.listed() == [], "listed within the hour"
    assert world.fake.rooms_read() == set(), "Discord names nothing new anywhere"

    world.fake.archived[GENERAL].append(_archived(wrapped, GENERAL, "wrapped", days=3))
    world.fake.say(wrapped, "wrapped up")
    world.fake.gone.add(old_plan)
    world.fake.requests.clear()
    sweeping = world.worker(at=later + timedelta(hours=2), sweep_pages=10)
    await sweeping.pass_once()
    assert world.fake.listed() == [GENERAL, NEWS, FORUM], "one page each, back to the last seen"
    assert await world.texts(wrapped) == ["wrapped up"]
    assert await world.texts(old_plan) == ["the old plan"], "one sign: kept"
    await sweeping.pass_once()
    assert await world.texts(old_plan) == [], "gone again, so removed"
    assert await world.texts(solved) == ["it is solved"]


# --- erasure ---------------------------------------------------------------------------------


async def test_an_erased_person_stays_out_of_every_later_copy(world: World) -> None:
    """Erasure removes what the person wrote and their mentions, and every later read (the
    re-reads, a whole copy again) leaves them out."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    world.fake.say(GENERAL, "my salary is 90k", author="501")
    world.fake.say(PUBLIC, "ask <@501> about it")
    world.fake.messages[PUBLIC][-1]["mentions"] = [{"id": "501"}]
    worker = world.worker(recheck_pages=5, sweep_pages=10, at=START + timedelta(hours=12))
    await worker.pass_once()
    assert "90k" in await world.windows()

    person: dict[str, Any] = {
        "account_id": uuid.uuid4(),
        "chat_users": ((world.tenant_id, "discord", "501"),),
        "external": (),
        "schema": world.schema,
    }
    async with world.sessions.begin() as s:
        assert await history_store.count_person(s, **person) == 2
        assert await history_store.erase_person(s, **person) == 2
    assert "90k" not in await world.windows(), "its window is emptied at once"

    await worker.pass_once()  # the re-reads
    general = world.fake.channels[0]
    general["permission_overwrites"] = DENY_HISTORY
    await worker.pass_once()
    del general["permission_overwrites"]
    await worker.pass_once()  # a whole copy again
    assert await world.rows("SELECT count(*) FROM {s}.messages WHERE author = '501'") == [(0,)]
    assert "ask @former member about it" in await world.texts(PUBLIC)
    windows = await world.windows()
    assert "90k" not in windows and "501" not in windows
    assert "ask @former member about it" in windows
    async with world.sessions.begin() as s:
        assert await history_store.count_person(s, **person) == 0


async def _put_by(conn: Any, world: World, msg_id: str, author: str) -> bool:
    """One message by `author`, written as a worker's page writes it."""
    sql = (
        f"SELECT {world.schema}.put_message(CAST(:t AS uuid), :id, :room, :room, NULL, :sent,"
        " :author, false, CAST(:none AS text[]), 'a page', NULL, false,"
        f" {world.schema}.next_stamp(), CAST(:part AS uuid), '#general', CAST(:none AS text[]),"
        " NULL)"
    )
    args: dict[str, Any] = {
        "t": world.tenant_id,
        "id": msg_id,
        "room": f"{ROOM}{GENERAL}",
        "sent": START,
        "author": author,
        "none": [],
        "part": uuid.uuid4(),
    }
    return (await conn.execute(text(sql), args)).scalar_one()


async def _waiting(world: World, mode: str) -> None:
    """Until a session waits for the workspace's erasure lock in `mode`."""
    sql = (
        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
        f" AND mode = '{mode}' AND objsubid = 1 AND ((classid::bigint << 32) | objid::bigint)"
        f" = {{s}}.lock_key('{world.tenant_id}', '*erasure*')"
    )
    for _ in range(500):
        if (await world.rows(sql))[0][0]:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"nothing waited for the erasure lock ({mode})")


async def test_erasure_and_a_page_on_two_connections_never_interleave(world: World) -> None:
    """A page under way holds the workspace's erasure lock shared: the erasure waits, then
    removes what the page wrote. An erasure under way holds it exclusively: the page waits,
    then is refused."""
    person: dict[str, Any] = {
        "account_id": uuid.uuid4(),
        "chat_users": ((world.tenant_id, "discord", "501"),),
        "external": (),
        "schema": world.schema,
    }

    async def erase() -> int:
        async with world.sessions.begin() as s:
            return await history_store.erase_person(s, **person)

    async with Writer.hold(world.writer, world.tenant_id, "discord", schema=world.schema) as w:
        assert w is not None
        conn = w._conn  # pyright: ignore[reportPrivateUsage]
        async with conn.begin():
            assert await _put_by(conn, world, "1", "501")
            erasing = asyncio.create_task(erase())
            await _waiting(world, "ExclusiveLock")
        assert await erasing == 1, "the page's message, removed once the page landed"

        async def page() -> bool:
            async with conn.begin():
                return await _put_by(conn, world, "2", "501")

        async with world.sessions.begin() as s:
            await history_store.erase_person(s, **person)
            writing = asyncio.create_task(page())
            await _waiting(world, "ShareLock")
        assert await writing is False, "refused: its author was erased first"
    assert await world.rows("SELECT count(*) FROM {s}.messages WHERE author = '501'") == [(0,)]


# --- bounded and stoppable ----------------------------------------------------------------


def _no_board(world: World) -> None:
    """Without the room only the policy test leaves out, so every room is copied."""
    world.fake.channels = [c for c in world.fake.channels if c["id"] != SECRET]


async def test_a_budget_ends_a_pass_early_and_the_next_pass_goes_on(world: World) -> None:
    """One page per room and three per workspace: the first pass reads the general room's
    first page, its thread and the news room, and records both as incomplete; the passes
    after go on from there until every room is read to its end."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    worker = world.worker(room_pages=1, workspace_pages=3)
    with capture_logs() as logs:
        await worker.pass_once()
    assert [e["finished"] for e in logs if e["event"] == "history_sync.pass_done"] == [False]
    assert world.fake.rooms_read() == {GENERAL, PUBLIC, NEWS}
    assert await world.passes() == {
        GENERAL: (False, f"more to copy in {GENERAL}"),
        NEWS: (False, "more to copy"),
    }
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(103,)]

    world.fake.requests.clear()
    for _ in range(5):
        with capture_logs() as logs:
            await worker.pass_once()
        if [e["finished"] for e in logs if e["event"] == "history_sync.pass_done"] == [True]:
            break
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
    after = world.fake.read(GENERAL)[0].url.params["after"]
    assert after == world.fake.ids(GENERAL)[99], "from the cursor"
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


# --- Discord failing ------------------------------------------------------------------------


async def test_rate_limits_server_errors_and_dropped_connections_are_waited_out(
    world: World,
) -> None:
    await world.switch("spaces", "shadow")
    _no_board(world)
    general = f"/channels/{GENERAL}/messages"
    world.fake.failures[general] = [503]
    world.fake.busy_once[general] = 2.5
    world.fake.failures[f"/channels/{NEWS}/messages"] = [httpx.ConnectError("reset")]
    await world.worker().pass_once()
    assert world.slept == [2.0, 2.5, 2.0]
    assert await world.passes() == dict.fromkeys((GENERAL, NEWS, FORUM), (True, None))
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(154,)]


def _limited(
    script: dict[str, list[httpx.Response]],
) -> tuple[DiscordReader, list[float], list[tuple[str, float]]]:
    """A reader of a Discord that answers each path from `script` first (then 200), with a
    clock the reader's waits move: the waits, and each request with the time it was sent."""
    clock = [0.0]
    slept: list[float] = []
    sent: list[tuple[str, float]] = []

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api/v10")
        sent.append((path, clock[0]))
        queue = script.get(path)
        return queue.pop(0) if queue else httpx.Response(200, json={"id": "1"})

    async def sleep(seconds: float) -> None:
        slept.append(seconds)
        clock[0] += seconds

    reader = DiscordReader(
        "token", transport=httpx.MockTransport(handle), sleep=sleep, clock=lambda: clock[0]
    )
    return reader, slept, sent


async def test_a_long_rate_limit_is_waited_out_a_minute_at_a_time() -> None:
    reader, slept, sent = _limited(
        {"/channels/1": [httpx.Response(429, json={"retry_after": 150.0})]}
    )
    await reader.channel("1")
    await reader.aclose()
    assert slept == [60.0, 60.0, 30.0]
    assert sent == [("/channels/1", 0.0), ("/channels/1", 150.0)]


async def test_a_global_rate_limit_holds_every_later_request_until_it_ends() -> None:
    """Discord's last answer is still a global limit: the read fails, and the next one, for
    another room or workspace, is not sent before the limit ends."""
    reader, _, sent = _limited(
        {
            "/channels/1": [
                httpx.Response(429, json={"retry_after": 90.0, "global": True}) for _ in range(3)
            ]
        }
    )
    with pytest.raises(ReadFailed):
        await reader.channel("1")
    await reader.channel("2")
    await reader.aclose()
    assert sent == [
        ("/channels/1", 0.0),
        ("/channels/1", 90.0),
        ("/channels/1", 180.0),
        ("/channels/2", 270.0),
    ]


async def test_a_rate_limit_named_only_in_its_header_is_kept() -> None:
    limited = httpx.Response(429, json={"message": "slow down"}, headers={"retry-after": "7"})
    reader, slept, sent = _limited({"/channels/1": [limited]})
    await reader.channel("1")
    await reader.aclose()
    assert slept == [7.0]
    assert sent[-1] == ("/channels/1", 7.0)


async def test_discord_failing_three_times_ends_the_pass_and_the_next_goes_on(
    world: World,
) -> None:
    await world.switch("spaces", "shadow")
    _no_board(world)
    world.fake.failures[f"/channels/{GENERAL}/messages"] = [502, 500, 503]
    worker = world.worker()
    with capture_logs() as logs:
        await worker.pass_once()
    assert world.slept == [2.0, 4.0], "no wait after the last try"
    assert [e["finished"] for e in logs if e["event"] == "history_sync.pass_done"] == [False]
    assert await world.passes() == {GENERAL: (False, "Discord did not answer: 503")}
    assert world.fake.rooms_read() == {GENERAL}, "the workspace's pass ends there"

    await worker.pass_once()
    assert await world.passes() == dict.fromkeys((GENERAL, NEWS, FORUM), (True, None))
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(154,)]


async def test_a_crash_mid_page_keeps_the_pages_before_and_the_next_pass_resumes(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The second page's write fails after some of its messages were stored: none of that
    page stays, the cursor stays after the first, and the next pass reads from there."""
    await world.switch("spaces", "shadow")
    _no_board(world)
    real = Writer.write_page
    calls: list[int] = []

    async def torn(self: Writer, messages: Sequence[ChatMessage], **kwargs: Any) -> int:
        calls.append(len(messages))
        if len(calls) == 2:
            messages = [*messages, replace(messages[0], id=cast(Any, None))]
        return await real(self, messages, **kwargs)

    monkeypatch.setattr(Writer, "write_page", torn)
    with capture_logs() as logs:
        await world.worker().pass_once()
    assert "history_sync.pass_failed" in [e["event"] for e in logs]
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(100,)]
    (token,) = (
        await world.rows(f"SELECT cursor FROM {{s}}.passes WHERE unit = '{ROOM}{GENERAL}'")
    )[0]
    assert json.loads(token)["read"][GENERAL] == world.fake.ids(GENERAL)[99]

    monkeypatch.undo()
    world.fake.requests.clear()
    await world.worker().pass_once()
    assert world.fake.read(GENERAL)[0].url.params["after"] == world.fake.ids(GENERAL)[99]
    assert await world.rows("SELECT count(*) FROM {s}.messages") == [(154,)]
    assert await world.passes() == dict.fromkeys((GENERAL, NEWS, FORUM), (True, None))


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
    world: World, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Postgres refuses a text with a NUL byte (the worker drops one; here it is let
    through); the error goes through the production log chain without the values the
    statement carried."""
    await world.switch("spaces", "shadow")
    world.fake.messages[NEWS].clear()
    world.fake.say(NEWS, "the merger plan\x00", files=("salary-review.xlsx",))
    monkeypatch.setattr(discord_source, "_clean", _as_is)  # let the NUL through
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


# --- meaning vectors -----------------------------------------------------------------------


Reply = httpx.Response | Callable[[list[str]], Awaitable[httpx.Response | None]]


def _provider(*replies: Reply) -> tuple[list[dict[str, Any]], Embedder, list[float]]:
    """The embeddings provider at the HTTP boundary: `replies` first (a response, or a step
    given the texts that may wait and may answer), then vectors."""
    sent: list[dict[str, Any]] = []
    slept: list[float] = []
    queue = list(replies)

    async def handle(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        sent.append({"url": str(request.url), "auth": request.headers["Authorization"], **body})
        reply = queue.pop(0) if queue else None
        if callable(reply):
            reply = await reply(body["input"])
        if reply is not None:
            return reply
        rows = [{"index": i, "embedding": [3.0, 4.0] + [0.0] * 1022} for i in range(len(body["input"]))]  # fmt: skip
        return httpx.Response(200, json={"data": rows})

    async def sleep(seconds: float) -> None:
        slept.append(seconds)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    return sent, Embedder("provider-key", client=client, sleep=sleep), slept


async def _with_vectors(world: World) -> tuple[int, int]:
    ((vectors, texts),) = await world.rows(
        "SELECT count(*) FILTER (WHERE embedding IS NOT NULL), count(*) FILTER (WHERE text <> '')"
        " FROM {s}.parts"
    )
    return vectors, texts


def _embedded(logs: list[Any]) -> dict[str, Any]:
    return next(e for e in logs if e["event"] == "history_sync.embed_done")


async def test_a_meaning_pass_gives_new_windows_vectors_within_its_cap(world: World) -> None:
    """The newest windows without a vector go to the provider in batches, as their room's
    name and text, up to the pass's cap; the rest wait for the next pass."""
    await world.switch("history_search", "on")
    sent, embedder, _ = _provider()
    worker = world.worker(embedder=embedder, embed_batch=2, embed_cap=3)
    await worker.pass_once()
    assert sent == [], "the copy pass sends nothing"
    with capture_logs() as logs:
        await worker.embed_once()
    assert (_embedded(logs)["embedded"], _embedded(logs)["stopped"]) == (3, None)
    assert [len(s["input"]) for s in sent] == [2, 1]
    assert {(s["url"], s["model"], s["auth"]) for s in sent} == {
        (URL, MODEL, "Bearer provider-key")
    }
    assert all(
        text.startswith("#") or " in #" in text.split("\n")[0] for s in sent for text in s["input"]
    )
    vectors, texts = await _with_vectors(world)
    assert vectors == 3 < texts
    ((vector,),) = await world.rows(
        "SELECT embedding FROM {s}.parts WHERE embedding IS NOT NULL LIMIT 1"
    )
    assert vector[:3] == pytest.approx([0.6, 0.8, 0.0]) and len(vector) == 384, (
        "the first 384, scaled to one"
    )
    await world.worker(embedder=embedder, embed_cap=1000).embed_once()
    assert await _with_vectors(world) == (texts, texts)


async def test_with_history_search_off_nothing_goes_to_the_provider_though_spaces_copies(
    world: World,
) -> None:
    """The key is set and Spaces keeps the copy, but history search is Off: no window is
    sent. Report only sends them, as On does."""
    await world.switch("spaces", "shadow")
    await world.switch("history_search", "off")
    sent, embedder, _ = _provider()
    worker = world.worker(embedder=embedder, embed_cap=100)
    await worker.pass_once()
    await worker.embed_once()
    assert sent == [] and (await _with_vectors(world))[0] == 0
    assert (await _with_vectors(world))[1] > 0, "the copy was kept"
    await world.switch("history_search", "shadow")
    await worker.embed_once()
    assert sent and (await _with_vectors(world))[0] > 0


async def test_the_provider_s_limits_end_the_vectors_and_the_next_pass_goes_on(
    world: World,
) -> None:
    """A rate limit is waited out as the provider asks, then tried again; past the tries the
    pass's vectors stop, and the next pass goes on."""
    await world.switch("history_search", "on")
    limited = httpx.Response(429, headers={"Retry-After": "0.5"})
    sent, embedder, slept = _provider(*([limited] * 4))
    worker = world.worker(embedder=embedder, embed_cap=100)
    await worker.pass_once()
    with capture_logs() as logs:
        await worker.embed_once()
    assert (_embedded(logs)["embedded"], _embedded(logs)["stopped"]) == (0, "busy")
    assert (len(sent), slept) == (4, [0.5, 0.5, 0.5])
    await worker.embed_once()
    vectors, texts = await _with_vectors(world)
    assert vectors == texts > 0


async def test_copying_goes_on_in_every_workspace_while_the_provider_is_slow(
    world: World,
) -> None:
    """While the provider holds a request, copy passes go on, over this workspace and the
    next; told to stop, the meaning pass gives up the request and the worker ends."""
    await world.switch("history_search", "on")
    other = uuid.uuid4()
    async with world.sessions.begin() as s:
        await make_tenant(s, workspace_id="800000000000000777", id=other)
        await set_feature_value(
            s,
            tenant_id=other,
            target=FeatureTarget("workspace"),
            key="spaces",
            value="shadow",
            set_by=None,
            surface="cli",
        )
    asked = asyncio.Event()

    async def slow(_texts: list[str]) -> None:
        asked.set()
        await asyncio.Event().wait()  # never answers; the stop ends it

    sent, embedder, _ = _provider(slow)
    try:
        await world.worker().pass_once()  # windows to send
        worker = world.worker(embedder=embedder, embed_cap=100)
        with capture_logs() as logs:
            running = asyncio.create_task(worker.run(interval_s=0.01))
            await asyncio.wait_for(asked.wait(), 5)

            def copied(tenant: uuid.UUID) -> int:
                return sum(
                    e.get("tenant_id") == str(tenant) and e["event"].startswith("history_sync.pass")
                    for e in logs
                )

            mine, theirs = copied(world.tenant_id), copied(other)
            world.fake.say(GENERAL, "said while the provider waits")
            for _ in range(500):
                if copied(world.tenant_id) > mine + 1 and copied(other) > theirs + 1:
                    break
                await asyncio.sleep(0.01)
            assert copied(world.tenant_id) > mine + 1 and copied(other) > theirs + 1
            assert not running.done() and len(sent) == 1, "the provider still holds the request"
            assert "said while the provider waits" in " ".join(await world.texts(GENERAL))
            world.stop.set()
            await asyncio.wait_for(running, 5)
        assert _embedded(logs)["stopped"] == "stopped"
    finally:
        async with world.sessions.begin() as s:
            await delete_tenant(s, tenant_id=other)


async def test_a_pass_s_vectors_stop_at_its_time_limit_and_between_batches_when_told(
    world: World,
) -> None:
    await world.switch("history_search", "on")
    await world.worker().pass_once()

    async def never(_texts: list[str]) -> None:
        await asyncio.Event().wait()

    sent, embedder, _ = _provider(never)
    with capture_logs() as logs:
        await world.worker(embedder=embedder, embed_cap=100, embed_seconds=0.05).embed_once()
    assert (_embedded(logs)["stopped"], len(sent)) == ("time", 1)

    async def stop_after(_texts: list[str]) -> None:
        world.stop.set()  # answered, then no batch after it

    sent, embedder, _ = _provider(stop_after)
    with capture_logs() as logs:
        await world.worker(embedder=embedder, embed_batch=2, embed_cap=100).embed_once()
    assert (_embedded(logs)["embedded"], _embedded(logs)["stopped"], len(sent)) == (2, "stopped", 1)


async def test_a_window_the_provider_refuses_alone_is_marked_and_the_rest_go_on(
    world: World,
) -> None:
    """A batch refused for its text is sent again one by one: the window refused alone is
    marked and not sent again until its text changes. A provider that refuses every window
    alone, or refuses the key, marks nothing."""
    await world.switch("history_search", "on")
    world.fake.say(NEWS, "the poison pill")
    await world.worker().pass_once()

    async def refuse_poison(texts: list[str]) -> httpx.Response | None:
        return httpx.Response(400) if any("poison" in t for t in texts) else None

    sent, embedder, _ = _provider(*([refuse_poison] * 400))
    with capture_logs() as logs:
        await world.worker(embedder=embedder, embed_batch=100, embed_cap=1000).embed_once()
    vectors, texts = await _with_vectors(world)
    assert (_embedded(logs)["refused"], _embedded(logs)["stopped"], vectors) == (1, None, texts - 1)
    refused = await world.rows("SELECT text FROM {s}.parts WHERE refused = version")
    assert len(refused) == 1 and "poison" in refused[0][0]
    count = len(sent)
    await world.worker(embedder=embedder, embed_cap=1000).embed_once()
    assert len(sent) == count, "not sent again"

    async with world.sessions.begin() as s:
        await s.execute(text(f"UPDATE {world.schema}.parts SET embedding = NULL, refused = NULL"))
    for reply, why in ((httpx.Response(400), "failed"), (httpx.Response(401), "failed")):
        sent, embedder, _ = _provider(*([reply] * 400))
        with capture_logs() as logs:
            await world.worker(embedder=embedder, embed_cap=1000).embed_once()
        assert _embedded(logs)["stopped"] == why
        assert await world.rows("SELECT 1 FROM {s}.parts WHERE refused IS NOT NULL") == []
        assert len(sent) == (1 + min(texts, 100) if reply.status_code == 400 else 1)
