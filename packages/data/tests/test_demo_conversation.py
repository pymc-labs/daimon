"""The demo as a booted stack: a database of its own, seeded, the demo's two servers (Server history
on, and off) started in processes of their own, the operator's `daimon` commands run as
processes, and the scripted conversation's calls sent to the servers over HTTP as two people in
two workspaces. The compose file's stack runs the same seed, servers and script.

The copy's proof boots more: the stand-in Discord server and the copy worker, through its
launcher, each in a process of its own, and runs the proof's script before the demo's own.
There is no running bot: main's read of the server, the directory step and the mark writer run
in the driver's process (`daimon.testing.demo.copy_side`).

Over 5 seconds on purpose: the servers are real ones, started as uvicorn starts them, and the
commands are the real `daimon`, because the point is the tool path over HTTP and the operator's
path as typed; a server's start alone takes several seconds, and so does each command's.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
from collections import Counter
from collections.abc import AsyncIterator, Iterable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from daimon.core.audience import as_given, scope
from daimon.core.directory import AskedFrom, build_audience
from daimon.core.ids import TenantId
from daimon.data.copy import Store, Worker
from daimon.data.engine.run import Counts
from daimon.data.read_tool import read_demo
from daimon.data.runners import RUNNERS
from daimon.data.sources import commands
from daimon.testing.copy_env import SETTINGS, TOKEN
from daimon.testing.data_template import DataTemplate, clone_database, drop_database, superuser
from daimon.testing.data_world import DataDb, World, call_receipt
from daimon.testing.demo import (
    COPY_GUILD,
    DEFAULT_SCRIPT,
    FRESH_FOR,
    LOGIN,
    PREFIX_ENV,
    PROOF_SCRIPT,
    WORKSPACES,
    CopyStack,
    Refusal,
    Script,
    Seeded,
    Server,
    Stack,
    converse,
    seed,
)
from daimon.testing.demo.seeding import discord_id
from daimon.testing.sources.made_up_chat import MadeUpChat
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

PASSWORD = "demo-app-pass"
SECRET = "demo-only-secret-demo-only-secret-0123"
CRYPTO_KEY = "ZGVtby1vbmx5LWtleS1kZW1vLW9ubHkta2V5LTAxMjM="
"""A throwaway Fernet key, as the compose file's."""
REQUIRE_VECTOR = os.environ.get("DAIMON_REQUIRE_VECTOR") == "1"
STARTS_WITHIN = 60.0
"""Seconds a server and the stand-in have to answer."""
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


@dataclass(frozen=True, slots=True)
class Booted:
    """The stack the driver runs against, the store login's URL, and each server's log."""

    stack: Stack
    data_url: str
    logs: Mapping[Server, Path]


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


@asynccontextmanager
async def _servers(env: Mapping[str, str], logs: Path) -> AsyncIterator[dict[Server, str]]:
    """The demo's two servers, Server history and Add-on tools on and off, started together, each logging to
    ``<logs>/<on|off>.log``; each one's MCP URL."""
    ports: dict[Server, int] = {"on": _free_port(), "off": _free_port()}
    started: dict[Server, subprocess.Popen[bytes]] = {}
    try:
        for server, port in ports.items():
            with (logs / f"{server}.log").open("wb") as out:
                started[server] = subprocess.Popen(
                    [sys.executable, "-m", "uvicorn", "daimon.adapters.mcp.server:create_mcp_app",
                     "--factory", "--host", "127.0.0.1", "--port", str(port)],
                    env={**env, "DAIMON_MCP__PUBLIC_URL": f"http://127.0.0.1:{port}",
                         "DAIMON_FEATURES__SERVER_HISTORY": server,
                         "DAIMON_FEATURES__ADDON_TOOLS": server},
                    stdout=out, stderr=subprocess.STDOUT,
                )  # fmt: skip
        await asyncio.gather(
            *(_healthy(f"http://127.0.0.1:{ports[s]}/healthz", p) for s, p in started.items())
        )
        yield {server: f"http://127.0.0.1:{port}/mcp" for server, port in ports.items()}
    finally:
        for process in started.values():
            process.terminate()
        for process in started.values():
            process.wait(timeout=10)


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
        env = {
            **os.environ,
            "PYTHONUNBUFFERED": "1",
            "DAIMON_DATABASE__URL": owner_url,
            "DAIMON_DATA_STORE__URL": data_url,
            PREFIX_ENV: data_template.prefix,
            "DAIMON_MCP__JWT_SECRET": SECRET,
            "DAIMON_CRYPTO__KEYS": CRYPTO_KEY,
            # The operator's commands say when nothing reads what they change; here it does.
            "DAIMON_FEATURES__SERVER_HISTORY": "on",
            "DAIMON_FEATURES__ADDON_TOOLS": "on",
        }
        async with _servers(env, tmp_path) as servers:
            logs: dict[Server, Path] = {server: tmp_path / f"{server}.log" for server in servers}
            yield Booted(Stack(owner_url, SECRET, servers, env), data_url, logs)
    finally:
        await drop_database(data_template, database)


type Logged = tuple[str, tuple[tuple[str, str], ...]]
"""An error line of a server's log: its event, and each exception's type and words."""
REFUSED_EVENT = "Error calling tool 'call_tool'"
"""What FastMCP logs, at error level, for a call through its `call_tool` that is refused. It
names the proxy, not the tool asked for; the refusal's answer is the exception's words."""


def _errors(log: str) -> Counter[Logged]:
    """Each line of a server's log at error level or above, counted."""
    lines = (json.loads(line) for line in log.splitlines() if line.startswith("{"))
    return Counter(
        (line["event"], tuple((e["exc_type"], e["exc_value"]) for e in line.get("exception", [])))
        for line in lines
        if line["level"] in ("error", "critical")
    )


def _refusals(answers: Iterable[str]) -> Counter[Logged]:
    """The error lines a server logs for the refused calls whose answers are ``answers``."""
    return Counter((REFUSED_EVENT, (("ToolError", answer),)) for answer in answers)


def _line(event: str, exc_type: str, words: str) -> str:
    exception = [{"exc_type": exc_type, "exc_value": words}]
    return json.dumps({"event": event, "level": "error", "exception": exception})


#: Server logs against one refused call answered "refused", and whether they hold.
LOGS: Mapping[str, tuple[list[str], bool]] = {
    "the refusal": ([_line(REFUSED_EVENT, "ToolError", "refused")], True),
    "the refusal and another tool error": (
        [_line(REFUSED_EVENT, "ToolError", "refused"), _line(REFUSED_EVENT, "ToolError", "boom")],
        False,
    ),
    "the refusal twice": ([_line(REFUSED_EVENT, "ToolError", "refused")] * 2, False),
    "no refusal": ([], False),
    "another error instead": ([_line("Exception in ASGI application", "KeyError", "x")], False),
}


@pytest.mark.parametrize("log", list(LOGS))
def test_a_server_logs_no_error_but_each_refused_call(log: str) -> None:
    lines, holds = LOGS[log]
    assert (_errors("\n".join(lines)) == _refusals(["refused"])) is holds


async def test_the_scripted_conversation_holds_against_a_booted_server(booted: Booted) -> None:
    """The batch's proof, as `script.json` writes it. The operator applies the first
    workspace's file, binds its notes connection and links alice and bob; each then reads the
    notes they or every reader of the room may read, and nothing more, through each revision,
    an unlink and a loss applied without confirmation. The slice's turns run unchanged: a
    search for "budget", one day, gives the day the word is in, where the made-up vectors alone
    rank another day first and a plain read lists another first; one for "quarterly outlook",
    whose words are in no day, finds nothing: a search is by words only; bob cannot undo
    alice's rename of a day he reads, asked where she made it, and she then can. Every answered
    call left one receipt of its own and every refused call none, and no receipt holds a title;
    the named receipts hold the decision's items, revision and place. The second workspace
    names the same connection and binds none: the tool is not offered there, refused as a name
    the server does not have. The second server, Server history and Add-on tools off, offers
    neither the notes tool
    nor Server history's own, and refuses both. Each server logs an error for each call it refused,
    and nothing else."""
    done = await converse([DEFAULT_SCRIPT], booted.stack)
    calls = [c for turn in Script.load().turns for c in turn.calls]
    # Each call not offered is compared with one call of a name the server does not have.
    assert len(done.refused) == sum(bool(c.refused) + c.not_offered for c in calls)
    _logged_only_refusals(booted, done.refused)


def _logged_only_refusals(booted: Booted, refused: Iterable[Refusal]) -> None:
    """Each server logged an error for each call it refused, and nothing else."""
    logged = {server: _errors(log.read_text()) for server, log in booted.logs.items()}
    assert logged == {
        server: _refusals(r.answer for r in refused if r.server == server) for server in booted.logs
    }


@pytest.mark.booted
async def test_the_data_chain_holds_against_a_booted_stack(booted: Booted, tmp_path: Path) -> None:
    """The copy's proof, then the demo's own script, against the booted server with the
    stand-in and the copy worker in processes of their own. There is no running bot: main's
    read, the directory step and the mark writer run in the driver's process. A server of its
    own is copied (`COPY_GUILD`) through the worker, read room by room as each room's copy
    ends, and read only as Discord lets each person read it, while the stand-in deletes,
    refuses, holds requests and rate-limits. The server logs an error for each call the
    script expects refused, of the type and with the words it expects, and no other.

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
        standin_log, booted.stack.env,
    )  # fmt: skip
    launcher = ["daimon.testing.discord_standin.launcher", booted.data_url, standin_url]
    worker = _Worker([*launcher, *WORKER_PACE], worker_log, booted.stack.env)
    try:
        await _healthy(f"{standin_url}/control", standin, post=True)
        copy = CopyStack(booted.data_url, standin_url, worker)
        done = await converse([PROOF_SCRIPT, DEFAULT_SCRIPT], replace(booted.stack, copy=copy))
    finally:
        _stop(worker.process, standin)
    assert all(line.startswith("ok  ") for line in done.held), done.held
    _logged_only_refusals(booted, done.refused)
    assert done.refused, "the proof expects refusals"


async def test_the_seed_runs_again_after_a_failure_and_renews_the_directory(
    data_template: DataTemplate, data_db: DataDb, demo_login: None
) -> None:
    """A seed that failed partway finishes when it is run again, and each run renews main's
    room facts of each workspace it stores, which a demo left for a week would otherwise
    outlive."""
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
    made = [one.created for one in first.values()]
    assert made == [False] + [True] * (len(WORKSPACES) - 1), "the failed run made one"
    assert [(one.tenant_id, one.accounts, one.created) for one in again.values()] == [
        (one.tenant_id, one.accounts, False) for one in first.values()
    ]
    app = data_db.engine()
    counted: list[tuple[object, ...]] = []
    try:
        for ws in (ws for ws in WORKSPACES.values() if ws.stored):
            async with app.begin() as conn:
                await scope(conn, ws.tenant_id)
                counts = await conn.execute(
                    text(
                        "SELECT (SELECT count(*) FROM data.records), "
                        "(SELECT count(*) FROM data.sources), "
                        "(SELECT fresh_until FROM data.ws_discord_audience_state)"
                    )
                )
                counted.append(tuple(counts.one()))
    finally:
        await app.dispose()
    until = later + FRESH_FOR
    # Each stored workspace's made-up chat, which holds its days, and its server's finished
    # copy, which tells a read the server's copy is set up (`seeding._server_copy`).
    assert counted == [(3, 2, until), (0, 2, until)], "three days in one, both renewed"


async def _seeded(data_template: DataTemplate, data_db: DataDb, now: datetime) -> Seeded:
    """The demo seeded into ``data_db``, as the demo stack seeds it: its first workspace."""
    owner_url, data_url = _urls(data_template, data_db.name)
    seeded = await seed(owner_url, data_url, PASSWORD, now=now, prefix=data_template.prefix)
    return seeded["first"]


#: The demo's first workspace's server, whose copy the seeded demo reads.
GUILD = WORKSPACES["first"].guild
#: The deployment's settings with Server history on, as the demo stack's server has them.
DEMO_ON = SETTINGS.model_copy(update={"features": {"server_history": "on"}})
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
        dm = WORKSPACES["first"].direct_chats["alice"].rsplit(":", 1)[1]
        asked = AskedFrom("discord", GUILD, dm, None, discord_id("alice"))
        audience = await build_audience(app, seeded.tenant_id, asked, now=now, rebuild=as_given)
        assert audience is not None
        found = await read_demo(app, audience, receipt=call_receipt(seeded.tenant_id))
        empty = await read_demo(
            app, audience, receipt=call_receipt(seeded.tenant_id), query="quarterly outlook"
        )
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
