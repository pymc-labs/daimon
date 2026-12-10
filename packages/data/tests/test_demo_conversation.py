"""The demo as a booted stack: a database of its own, seeded, the demo's server started in a
process of its own, and the scripted conversation's calls sent to it over HTTP as two people in
different places. The compose file's stack runs the same seed, server and script.

The copy's proof boots more: the stand-in Discord server and the copy worker, through its
launcher, each in a process of its own, and runs the proof's script before the demo's own.
There is no running bot: main's read of the server, the directory step and the mark writer run
in the driver's process (`daimon.testing.demo.copy_side`).

Over 5 seconds on purpose: the server is a real one, started as uvicorn starts it, because the
point is the tool path over HTTP; its start alone takes several seconds.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from daimon.core.audience import scope
from daimon.core.directory import AskedFrom, build_audience
from daimon.core.ids import TenantId
from daimon.data.copy import Store, Worker
from daimon.data.engine.run import Counts
from daimon.data.read_tool import read_demo
from daimon.data.runners import RUNNERS
from daimon.data.sources import commands
from daimon.testing.copy_env import SETTINGS, TOKEN
from daimon.testing.data_template import DataTemplate, clone_database, drop_database, superuser
from daimon.testing.data_world import DataDb, World
from daimon.testing.demo import (
    COPY_GUILD,
    FRESH_FOR,
    LOGIN,
    PREFIX_ENV,
    PROOF_SCRIPT,
    CopyStack,
    Script,
    Seeded,
    Stack,
    converse,
    seed,
)
from daimon.testing.demo.seeding import DIRECT_CHATS, GUILD, discord_id
from daimon.testing.sources.made_up_chat import MadeUpChat
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

PASSWORD = "demo-app-pass"
SECRET = "demo-only-secret-demo-only-secret-0123"
CRYPTO_KEY = "ZGVtby1vbmx5LWtleS1kZW1vLW9ubHkta2V5LTAxMjM="
"""A throwaway Fernet key, as the compose file's."""
REQUIRE_VECTOR = os.environ.get("DAIMON_REQUIRE_VECTOR") == "1"
STARTS_WITHIN = 60.0
"""Seconds the server and the stand-in have to answer."""
STOPS_WITHIN = 2.0
"""Seconds a process has to stop before it is killed: the stand-in gives a request it still
holds one of them (`timeout_graceful_shutdown`)."""
#: The stand-in's server: four days of four messages in each room the proof asks about,
#: ending on 1 December. Each room's day is a request the copy's budget paces (two a second).
STANDIN_WORLD = (
    "--days", "4", "--per-day", "4", "--end", "2026-12-01T00:00:00+00:00",
    "--rooms", "201,202,203,204,205,206,207,208,212",
)  # fmt: skip
#: The worker looks for work every half second, and a killed one's lease lapses in 0.4.
WORKER_PACE = ("--every", "0.5", "--lease", "0.4")
#: How the server logs a call it refused: the event, then the error's type.
REFUSAL = ("Error calling tool 'call_tool'", "ToolError")


@dataclass(frozen=True, slots=True)
class Booted:
    """A seeded database's owner URL and its store login's, the running server's MCP URL,
    its settings, and its log so far."""

    owner_url: str
    data_url: str
    mcp_url: str
    env: Mapping[str, str]
    log: Path


def _urls(t: DataTemplate, database: str) -> tuple[str, str]:
    """The database owner's URL and the store login's, as the seed and the server take them."""
    owner = t.url(t.migrate_role, database)
    login = t.url(f"{t.prefix}{LOGIN}", database).set(password=PASSWORD)
    return owner.render_as_string(hide_password=False), login.render_as_string(hide_password=False)


async def _offers_vector(t: DataTemplate, database: str) -> bool:
    db = DataDb(t, database).engine(t.migrate_role)
    try:
        async with db.connect() as conn:
            found = await conn.execute(
                text("SELECT EXISTS (SELECT FROM pg_available_extensions WHERE name = 'vector')")
            )
            return bool(found.scalar())
    finally:
        await db.dispose()


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


async def _healthy(url: str, server: subprocess.Popen[bytes], *, post: bool = False) -> None:
    """Until ``url`` answers 200 (to a POST of ``{}`` with ``post``)."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + STARTS_WITHIN
    async with httpx.AsyncClient() as client:
        while loop.time() < deadline:
            assert server.poll() is None, f"{url} stopped while starting"
            try:
                asked = client.post(url, json={}) if post else client.get(url, timeout=1)
                if (await asked).status_code == 200:
                    return
            except httpx.TransportError:
                pass
            await asyncio.sleep(0.1)
    raise AssertionError(f"{url} did not answer")


def _spawn(args: list[str], log: Path, env: Mapping[str, str]) -> subprocess.Popen[bytes]:
    """``python -m <args>``, its output appended to ``log``."""
    with log.open("ab") as out:
        return subprocess.Popen(
            [sys.executable, "-m", *args], env=env, stdout=out, stderr=subprocess.STDOUT
        )


def _stop(*processes: subprocess.Popen[bytes] | None) -> None:
    """Each process stopped, and killed if it has not stopped within `STOPS_WITHIN`."""
    for process in processes:
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                _ = process.wait(timeout=STOPS_WITHIN)
            except subprocess.TimeoutExpired:
                process.kill()
                _ = process.wait(timeout=10)


@dataclass
class _Worker:
    """The copy worker, through the stand-in's launcher, as a process the proof kills and
    starts."""

    args: list[str]
    log: Path
    env: Mapping[str, str]
    process: subprocess.Popen[bytes] | None = None

    async def kill(self) -> None:
        if self.process is not None:
            self.process.kill()
            _ = self.process.wait(timeout=10)

    async def start(self) -> None:
        self.process = _spawn(self.args, self.log, self.env)


@pytest_asyncio.fixture
async def demo_login(data_template: DataTemplate) -> AsyncIterator[None]:
    """Drops the store login the seed makes: a role is the server's, so it would outlive the
    test's database and show up among the run's roles."""
    yield
    async with superuser(data_template.server) as su:
        await su.execute(text(f'DROP ROLE IF EXISTS "{data_template.prefix}{LOGIN}"'))


@pytest_asyncio.fixture
async def booted(
    data_template: DataTemplate, demo_login: None, tmp_path: Path
) -> AsyncIterator[Booted]:
    database = await clone_database(data_template, "demo")
    owner_url, data_url = _urls(data_template, database)
    try:
        if not await _offers_vector(data_template, database):
            if REQUIRE_VECTOR:
                pytest.fail("DAIMON_REQUIRE_VECTOR=1, but this server does not offer pgvector")
            pytest.skip("the demo's database has pgvector, and this server does not offer it")
        await seed(
            owner_url, data_url, PASSWORD, now=datetime.now(UTC), prefix=data_template.prefix
        )
        port = _free_port()
        env = {
            **os.environ,
            "PYTHONUNBUFFERED": "1",
            "DAIMON_DATABASE__URL": owner_url,
            "DAIMON_DATA_STORE__URL": data_url,
            PREFIX_ENV: data_template.prefix,
            "DAIMON_MCP__JWT_SECRET": SECRET,
            "DAIMON_CRYPTO__KEYS": CRYPTO_KEY,
            "DAIMON_MCP__PUBLIC_URL": f"http://127.0.0.1:{port}",
            "DAIMON_FEATURES__DEMO_WORKSPACE": "on",
        }
        log = tmp_path / "server.log"
        server = _spawn(
            ["uvicorn", "daimon.adapters.mcp.server:create_mcp_app", "--factory",
             "--host", "127.0.0.1", "--port", str(port)],
            log, env,
        )  # fmt: skip
        try:
            await _healthy(f"http://127.0.0.1:{port}/healthz", server)
            yield Booted(owner_url, data_url, f"http://127.0.0.1:{port}/mcp", env, log)
        finally:
            _stop(server)
    finally:
        await drop_database(data_template, database)


def _errors(log: Path) -> list[tuple[str, str, str]]:
    """The server's log events at error level or above: each event, and its error's type and
    words ("" when it logged none)."""
    lines = (json.loads(line) for line in log.read_text().splitlines() if line.startswith("{"))
    out: list[tuple[str, str, str]] = []
    for line in lines:
        if line["level"] in ("error", "critical"):
            error = (line.get("exception") or [{}])[-1]
            out.append((line["event"], error.get("exc_type", ""), error.get("exc_value", "")))
    return out


async def test_the_scripted_conversation_holds_against_a_booted_server(booted: Booted) -> None:
    """Each path is proved by an answer only it gives. A search for "budget", one day, gives
    the day the word is in: the made-up vectors alone rank another day first, and a plain read
    lists another first. A search for "quarterly outlook", whose words are in no day, finds
    nothing: a search is by words only. bob cannot undo
    alice's rename of a day he reads, asked where she made it; she then can."""
    held = await converse([Script.load()], Stack(booted.owner_url, SECRET, booted.mcp_url))
    assert len(held) == 13 and all(line.startswith("ok  ") for line in held), held
    assert _errors(booted.log) == [], "the demo starts and answers with no error"


@pytest.mark.booted
async def test_the_data_chain_holds_against_a_booted_stack(booted: Booted, tmp_path: Path) -> None:
    """The copy's proof, then the demo's own script, against the booted server with the
    stand-in and the copy worker in processes of their own. There is no running bot: main's
    read, the directory step and the mark writer run in the driver's process. A server of its
    own is copied (`COPY_GUILD`) through the worker, read room by room as each room's copy
    ends, and read only as Discord lets each person read it, while the stand-in deletes,
    refuses, holds requests and rate-limits. The server logs an error for each call the
    script expects refused, of the type and with the words it expects, in its order, and no
    other.

    Its waits are on real processes: the server, the stand-in and the worker each start (a
    few seconds each; the worker twice, since one step kills it), a killed worker's lease
    lapses (0.4 s), Discord's limit is waited out (0.5 s), and one read waits out its own
    retries while permissions change: about 3 s, the read path's own waits in the booted
    server (`DemoPorts`), which no setting shortens and a test does not."""
    port = _free_port()
    standin_url = f"http://127.0.0.1:{port}"
    standin_log, worker_log = tmp_path / "standin.log", tmp_path / "worker.log"
    standin = _spawn(
        ["daimon.testing.discord_standin", str(port), "--guild", COPY_GUILD, *STANDIN_WORLD],
        standin_log, booted.env,
    )  # fmt: skip
    launcher = ["daimon.testing.discord_standin.launcher", booted.data_url, standin_url]
    worker = _Worker([*launcher, *WORKER_PACE], worker_log, booted.env)
    try:
        await _healthy(f"{standin_url}/control", standin, post=True)
        copy = CopyStack(booted.data_url, standin_url, worker)
        stack = Stack(booted.owner_url, SECRET, booted.mcp_url, copy, booted.env)
        scripts = [Script.load(PROOF_SCRIPT), Script.load()]
        held = await converse(scripts, stack)
    finally:
        _stop(worker.process, standin)
    assert all(line.startswith("ok  ") for line in held), held
    refused = [
        (*REFUSAL, call.refused)
        for script in scripts
        for turn in script.turns
        for call in turn.calls
        if call.refused is not None
    ]
    assert refused, "the proof expects refusals"
    assert _errors(booted.log) == refused, "an error only for each refusal the script expects"


async def test_the_seed_runs_again_after_a_failure_and_renews_the_directory(
    data_template: DataTemplate, data_db: DataDb, demo_login: None
) -> None:
    """A seed that failed partway finishes when it is run again, and each run renews main's
    room facts, which a demo left for a week would otherwise outlive."""
    owner_url, data_url = _urls(data_template, data_db.name)
    now = datetime(2026, 12, 8, 9, 0, tzinfo=UTC)

    async def source_went_away(world: World, chat: MadeUpChat, now: datetime) -> Counts:
        raise ConnectionError("the chat source went away")

    with pytest.raises(ConnectionError, match="went away"):
        await seed(owner_url, data_url, PASSWORD, now=now, prefix=data_template.prefix,
                   read_chat=source_went_away)  # fmt: skip
    first = await seed(owner_url, data_url, PASSWORD, now=now, prefix=data_template.prefix)
    later = now + timedelta(days=8)
    again = await seed(owner_url, data_url, PASSWORD, now=later, prefix=data_template.prefix)
    assert (first.created, again.created) == (False, False), "the failed run made the workspace"
    assert again.tenant_id == first.tenant_id and again.accounts == first.accounts
    app = data_db.engine()
    try:
        async with app.begin() as conn:
            await scope(conn, first.tenant_id)
            counts = await conn.execute(
                text(
                    "SELECT (SELECT count(*) FROM data.records), "
                    "(SELECT count(*) FROM data.sources), "
                    "(SELECT fresh_until FROM data.ws_discord_audience_state)"
                )
            )
            records, sources, until = counts.one()
    finally:
        await app.dispose()
    # The made-up chat, which holds the days, and the demo's server's finished copy, which
    # tells a read the server's copy is set up (`seeding._server_copy`).
    assert (records, sources) == (3, 2), "two sources, three days"
    assert until == later + FRESH_FOR, "main's room facts were renewed"


async def _seeded(data_template: DataTemplate, data_db: DataDb, now: datetime) -> Seeded:
    """The demo seeded into ``data_db``, as the demo stack seeds it."""
    owner_url, data_url = _urls(data_template, data_db.name)
    return await seed(owner_url, data_url, PASSWORD, now=now, prefix=data_template.prefix)


#: The deployment's settings with Demo chat on, as the demo stack's server has them.
DEMO_ON = SETTINGS.model_copy(update={"features": {"demo_workspace": "on"}})
#: Every row of the demo's sources that a copy pass could change, each as JSON.
_SOURCE_ROWS = {
    table: f"SELECT to_jsonb(x)::text FROM data.{table} x ORDER BY to_jsonb(x)::text"
    for table in ("sources", "source_work", "copy_positions", "records")
}


async def _rows(app: AsyncEngine, tenant_id: TenantId) -> dict[str, list[str]]:
    async with app.begin() as conn:
        await scope(conn, tenant_id)
        return {
            table: list((await conn.execute(text(sql))).scalars())
            for table, sql in _SOURCE_ROWS.items()
        }


async def test_a_copy_worker_asks_discord_nothing_about_the_seeded_demo(
    data_template: DataTemplate, data_db: DataDb, demo_login: None
) -> None:
    """The seeded demo's two sources: the made-up chat, and the demo's server's finished copy,
    on which nothing is ever due. A real pass of the copy worker, with a Discord that fails
    the test on any request, finds no work, asks nothing and changes no row of either."""
    seeded = await _seeded(data_template, data_db, datetime(2026, 12, 8, 9, 0, tzinfo=UTC))
    asked: list[str] = []

    def discord(request: httpx.Request) -> httpx.Response:
        asked.append(str(request.url))
        return httpx.Response(500)

    app = data_db.engine()
    try:
        before = await _rows(app, seeded.tenant_id)
        transport = httpx.MockTransport(discord)
        worker = Worker(Store(app, SETTINGS), TOKEN, "w", transport=transport, runners=RUNNERS)
        assert await worker.once() == "idle"
        after = await _rows(app, seeded.tenant_id)
    finally:
        await app.dispose()
    assert asked == [], "Discord was asked about the demo"
    assert len(before["sources"]) == 2 and len(before["copy_positions"]) > 0
    assert after == before


async def test_the_seeded_demo_reads_as_a_finished_copy(
    data_template: DataTemplate, data_db: DataDb, demo_login: None
) -> None:
    """The seeded demo, read as its tool reads it: alice reads her three days, and her search
    for words no day holds finds nothing, with the demo's server's copy kept and nothing
    owed, so she is told nothing matches, not that the copy is still being set up or still
    being copied. `daimon sources status` shows that copy published and up to date."""
    now = datetime(2026, 12, 8, 9, 0, tzinfo=UTC)
    seeded = await _seeded(data_template, data_db, now)
    app = data_db.engine()
    try:
        dm = DIRECT_CHATS["alice"].rsplit(":", 1)[1]
        asked = AskedFrom("discord", GUILD, dm, None, discord_id("alice"))
        audience = await build_audience(app, seeded.tenant_id, asked, now=now)
        assert audience is not None
        found = await read_demo(app, audience)
        empty = await read_demo(app, audience, query="quarterly outlook")
        place = commands.Place(seeded.tenant_id, None)
        reports = await commands.status(DEMO_ON, place, app)
    finally:
        await app.dispose()
    assert len(found.records) == 3 and found.notice() == ()
    assert (empty.records, empty.copy, empty.notice()) == ([], "kept", ())
    [report] = reports
    assert (report.guild, report.state, report.readable) == (GUILD, "up_to_date", True)
    assert commands.status_text(place, reports)[0] == f"Server {GUILD}: up to date."
    # No copy worker runs here, which the status says; nothing else is owed or wrong.
    assert [line.key for line in report.lines] == ["worker.silent"]
