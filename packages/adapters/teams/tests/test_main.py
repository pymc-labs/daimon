"""``__main__``: the adapter only boots when Teams settings exist, and stops cleanly."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import os
import signal
import socket
import sys
from collections.abc import Awaitable, Callable, Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
import uvicorn
from daimon.adapters.teams import __main__ as entrypoint
from daimon.adapters.teams import app as app_module
from daimon.adapters.teams import runtime as runtime_module
from daimon.adapters.teams.__main__ import (
    _Server,  # pyright: ignore[reportPrivateUsage]
    main,
)
from daimon.adapters.teams.http_service import TeamsHttpService, create_teams_http_service
from daimon.adapters.teams.lifecycle import TimedSender
from daimon.adapters.teams.runtime import build_runtime
from daimon.core import observability
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.errors import DefaultsError
from daimon.core.process_owner import HardExit, hold_owner_key
from daimon.core.turn.runtimes import import_channel_runtimes
from daimon.testing.asgi import asgi_lifespan
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from daimon.testing.silent_engines import ends_without_its_engines
from fastapi import FastAPI
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from .conftest import (
    ENTRA_TENANT_ID,
    TeamsApiFake,
    build_teams_client,
    make_message_activity,
    patched_turns,
    post_activity,
)
from .message_rows import Row, ask, change, left_by
from .message_rows import rows as message_rows


@pytest.fixture(autouse=True)
def teams_apps_register() -> None:
    """Not here: these processes register, or fail to, by themselves."""


@pytest.fixture(autouse=True)
def no_admission_reclaimer() -> None:
    """Not here: each process has its own connections, so the real loop runs."""


@pytest.fixture(autouse=True)
def no_message_pass() -> None:
    """Not here, for the same reason."""


@pytest.fixture
def process_logging_restored() -> Iterator[None]:
    """`main` sets logging up for the whole process. The plugin puts structlog and the exception
    hooks back after every test; this puts back the standard library's part."""
    names = (None, "fastmcp", "httpx", "httpcore", "google.genai")
    loggers = [logging.getLogger(n) for n in (*names, "uvicorn", "uvicorn.error", "uvicorn.access")]
    saved = [
        (each, each.level, each.handlers[:], each.filters[:], [h.formatter for h in each.handlers])
        for each in loggers
    ]
    installed = observability._installed  # pyright: ignore[reportPrivateUsage]
    factory, unraisable = logging.getLogRecordFactory(), sys.unraisablehook
    handle, render = logging.Handler.handle, logging.Handler.format
    yield
    for logger, level, handlers, filters, formatters in saved:
        logger.setLevel(level)
        logger.handlers[:], logger.filters[:] = handlers, filters
        for handler, formatter in zip(handlers, formatters, strict=True):
            handler.setFormatter(formatter)
    if not installed:
        logging.captureWarnings(False)
    logging.setLogRecordFactory(factory)
    sys.unraisablehook = unraisable
    logging.Handler.handle, logging.Handler.format = handle, render
    observability._installed = installed  # pyright: ignore[reportPrivateUsage]


async def test_main_exits_cleanly_without_teams_settings() -> None:
    settings = MagicMock()
    settings.teams = None
    with (
        patch("daimon.adapters.teams.__main__.load_settings", return_value=settings),
        pytest.raises(SystemExit) as exc,
    ):
        await main()
    assert exc.value.code == 0


async def test_main_requires_crypto_keys_for_token_decryption() -> None:
    settings = MagicMock()
    settings.crypto.keys = ()
    with (
        patch("daimon.adapters.teams.__main__.load_settings", return_value=settings),
        pytest.raises(SystemExit) as exc,
    ):
        await main()
    assert exc.value.code == 1


@pytest.mark.timeout(30)
async def test_serve_returns_after_a_stop_signal() -> None:
    """The cleanup after `serve` runs only then: uvicorn raises its own signals again."""
    raised: list[int] = []
    before = signal.signal(signal.SIGTERM, lambda sig, _frame: raised.append(sig))
    try:
        server = _Server(uvicorn.Config(FastAPI(), port=0, log_config=None))
        serving = asyncio.create_task(server.serve())
        while not server.started:
            await asyncio.sleep(0)
        signal.raise_signal(signal.SIGTERM)
        await serving
    finally:
        signal.signal(signal.SIGTERM, before)
    assert raised == [], "the signal reached the process, which ends it before the runtime closes"


@pytest.mark.parametrize("lost", [True, False])
async def test_a_process_that_lost_its_owner_key_stops_and_exits_with_an_error(
    teams_process_env: None,
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    stub_bot_token: None,
    teams_api_fake: TeamsApiFake,
    lost: bool,
) -> None:
    """The stop is a signal's; the exit code and the hard limit are its own. What reaches the
    real service between the loss and the closing of the socket is stored, not run."""
    monkeypatch.chdir(tmp_path)  # no .env
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    await provision_tenant(sessions, platform="teams", workspace_id=ENTRA_TENANT_ID)
    limits: list[float] = []
    services: list[TeamsHttpService] = []
    draining: list[bool] = []

    def service(**given: Any) -> TeamsHttpService:
        services.append(create_teams_http_service(**given))
        return services[-1]

    async def serve(server: uvicorn.Server) -> None:
        """uvicorn without its sockets: the app's real lifespan, until it is told to stop."""
        async with asgi_lifespan(services[0].app):
            await until_told(server)

    async def until_told(server: uvicorn.Server) -> None:
        if not lost:
            return
        assert not server.should_exit and not services[0].turns.draining
        async with db_nullpool_engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE message_workers "
                    "SET last_seen_at = clock_timestamp() - interval '141 seconds'"
                )
            )

        async def told_to_stop() -> bool:
            return server.should_exit

        assert await eventually(told_to_stop), "uvicorn stops as it does for a signal"
        draining.append(services[0].turns.draining)
        await post_activity(services[0], make_message_activity(text="hi", activity_id="late"))
        assert limits == [100], "a shutdown that hangs here is cut off"

    monkeypatch.setattr(entrypoint, "create_teams_http_service", service)
    monkeypatch.setattr(entrypoint, "configure_logging", MagicMock())  # global to the test run
    monkeypatch.setattr(uvicorn.Server, "serve", serve)
    build = functools.partial(
        build_runtime,
        make_engine=lambda *_, **__: sibling_nullpool_engine(db_nullpool_engine),
        hold_key=functools.partial(hold_owner_key, interval_s=0.01),
    )
    hard_exit = HardExit(pytest.fail, later=lambda after, _: limits.append(after))

    client = build_teams_client(teams_api_fake)
    if lost:
        with patched_turns() as turns, pytest.raises(SystemExit) as exc:
            await main(build=build, client=client, hard_exit=hard_exit)
        async with sessions() as session:
            stored = await session.execute(
                text("SELECT message_id, handled, message ->> 'text' FROM teams_message_admissions")
            )
            assert [tuple(row) for row in stored] == [("late", False, "hi")]
        assert turns == []
        assert exc.value.code == 1
        assert draining == [True], "intake ends with the loss, before uvicorn has shut down"
        assert limits == [100]
    else:
        await main(build=build, client=client, hard_exit=hard_exit)
        assert limits == [200]


@pytest.mark.parametrize("writes", [False, True])
async def test_a_stop_signal_ends_the_reclaims_while_a_request_is_still_open(
    process_logging_restored: None,
    teams_process_env: None,
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    stub_bot_token: None,
    teams_api_fake: TeamsApiFake,
    writes: bool,
) -> None:
    """uvicorn waits for the open request before the lifespan ends, and what this process
    took over meanwhile would only wait for the next one again. A process that records how
    messages end has a limit for it, and ends by itself. In another one a turn has its minute
    after the requests, and the last resort leaves room for both."""
    monkeypatch.chdir(tmp_path)  # no .env
    if writes:
        monkeypatch.setenv("DAIMON_FEATURES__TEAMS_MESSAGE_LIFECYCLE", "on")
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    await provision_tenant(sessions, platform="teams", workspace_id=ENTRA_TENANT_ID)
    servers: list[uvicorn.Server] = []
    services: list[TeamsHttpService] = []
    limits: list[float] = []
    steps: list[str] = []
    serve, drain = uvicorn.Server.serve, app_module.TeamsApp.drain

    def created(**given: Any) -> TeamsHttpService:
        services.append(create_teams_http_service(**given))
        return services[-1]

    async def turn() -> None:
        await draining.wait()
        steps.append("the turn ends")

    async def drained(self: app_module.TeamsApp, timeout: float) -> None:
        steps.append(f"a drain of {timeout:.0f} s")
        draining.set()
        await drain(self, timeout)

    async def on_loopback(server: uvicorn.Server) -> None:
        servers.append(server)
        await serve(server, sockets=[listening])

    draining = asyncio.Event()
    monkeypatch.setattr(entrypoint, "create_teams_http_service", created)
    monkeypatch.setattr(app_module.TeamsApp, "drain", drained)
    monkeypatch.setattr(uvicorn.Server, "serve", on_loopback)
    build = functools.partial(
        build_runtime,
        make_engine=lambda *_, **__: sibling_nullpool_engine(db_nullpool_engine),
    )

    async def started() -> bool:
        return running.done() or bool(servers and servers[0].started)

    async def request_open() -> bool:
        return any(getattr(c, "cycle", None) for c in servers[0].server_state.connections)

    async def told() -> bool:
        return servers[0].should_exit

    async def insert(message_id: str, *, handled: bool, age: timedelta) -> None:
        async with sessions.begin() as session:  # by a process that is gone
            await session.execute(
                text(
                    "INSERT INTO teams_message_admissions (tenant_id, channel_id, message_id,"
                    " conversation_id, owner_key, handled, message, sent_at, created_at)"
                    " SELECT id, 'a:chat', :message_id, 'a:chat', 1, :handled, '{}',"
                    " now() - CAST(:age AS interval), now() - CAST(:age AS interval) FROM tenants"
                ),
                {"message_id": message_id, "handled": handled, "age": age},
            )

    async def rows() -> dict[str, tuple[int, bool]]:
        async with sessions() as session:
            found = await session.execute(
                text("SELECT message_id, owner_key, handled FROM teams_message_admissions")
            )
            return {row.message_id: (row.owner_key, row.handled) for row in found}

    async def pruned() -> bool:
        return "expired" not in await rows()

    with (
        socket.create_server(("127.0.0.1", 0)) as listening,
        patch.object(app_module, "RECLAIM_INTERVAL_S", 0.01),
        patch.object(entrypoint, "HTTP_GRACE_S", 1),
    ):
        hard_exit = HardExit(pytest.fail, later=lambda after, _: limits.append(after))
        running = asyncio.create_task(
            main(build=build, client=build_teams_client(teams_api_fake), hard_exit=hard_exit)
        )
        client: asyncio.StreamWriter | None = None
        try:
            assert await eventually(started) and not running.done()
            _, client = await asyncio.open_connection(*listening.getsockname())
            client.write(b"POST /api/messages HTTP/1.1\r\nHost: test\r\nContent-Length: 9\r\n\r\n")
            await client.drain()
            assert await eventually(request_open)
            os.kill(os.getpid(), signal.SIGTERM)
            assert await eventually(told)
            await insert("left", handled=False, age=timedelta(0))
            if writes:
                async with hang_limit("the open request to be cut"):
                    await running
            else:
                assert servers[0].config.timeout_graceful_shutdown is None
                for _ in range(2):  # each pass reclaims, then prunes: the second saw the row
                    await insert("expired", handled=True, age=timedelta(hours=25))
                    assert await eventually(pruned)
                assert not running.done() and steps == [], "the request is still open"
                services[0].turns.spawn(turn(), name="a turn")
            assert await rows() == {"left": (1, False)}, "left for the next process"
        finally:
            if client is not None:
                client.close()
            for server in servers:
                server.should_exit = True
            async with hang_limit("the process to end"):
                await running
    assert await rows() == {"left": (1, False)}
    if not writes:
        assert steps == ["a drain of 60 s", "the turn ends"], "one wait after the other"
    assert limits == [100 if writes else 100 + 60 + 40]


@pytest.mark.parametrize("writes", [False, True])
async def test_an_exit_that_skips_the_drain_ends_a_writers_work_before_its_clients_close(
    process_logging_restored: None,
    teams_process_env: None,
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    stub_bot_token: None,
    teams_api_fake: TeamsApiFake,
    writes: bool,
) -> None:
    """uvicorn leaves the lifespan out after a second Ctrl+C, and raises when it can't serve."""
    monkeypatch.chdir(tmp_path)  # no .env
    if writes:
        monkeypatch.setenv("DAIMON_FEATURES__TEAMS_MESSAGE_LIFECYCLE", "on")
    steps: list[str] = []
    drain, cleanup = app_module.TeamsApp.drain, runtime_module.finish_cleanup

    async def drained(self: app_module.TeamsApp, timeout: float) -> None:
        await drain(self, timeout)
        steps.append(f"drained in {timeout}")

    async def closing(*given: Callable[[], Awaitable[None]]) -> None:
        steps.append("closing")
        await cleanup(*given)

    monkeypatch.setattr(app_module.TeamsApp, "drain", drained)
    monkeypatch.setattr(runtime_module, "finish_cleanup", closing)
    monkeypatch.setattr(uvicorn.Server, "serve", AsyncMock(side_effect=OSError("port taken")))
    build = functools.partial(
        build_runtime,
        make_engine=lambda *_, **__: sibling_nullpool_engine(db_nullpool_engine),
    )
    with pytest.raises(OSError, match="port taken"):
        await main(build=build, client=build_teams_client(teams_api_fake))
    assert steps == (["drained in 0", "closing"] if writes else ["closing"])


@pytest.mark.parametrize("writes", [False, True])
@pytest.mark.parametrize("how", ["second Ctrl+C", "serving error"])
async def test_an_exit_without_a_drain_closes_the_pass_before_the_owner_key_goes(
    process_logging_restored: None,
    teams_process_env: None,
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    stub_bot_token: None,
    teams_api_fake: TeamsApiFake,
    how: str,
    writes: bool,
) -> None:
    """It is telling somebody about a message right then. Given up after the key, the notice
    could still go out while the next process sends its own."""
    monkeypatch.chdir(tmp_path)  # no .env
    if writes:
        monkeypatch.setenv("DAIMON_FEATURES__TEAMS_MESSAGE_LIFECYCLE", "on")
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    await provision_tenant(sessions, platform="teams", workspace_id=ENTRA_TENANT_ID)
    owed = ask()
    await left_by(sessions, owed)
    await change(sessions, "ending = 'failed', handled = true", owed)
    steps: list[str] = []
    services: list[TeamsHttpService] = []
    sending = asyncio.Event()
    serve, cleanup = uvicorn.Server.serve, runtime_module.finish_cleanup

    def created(**given: Any) -> TeamsHttpService:
        services.append(create_teams_http_service(**given))
        return services[-1]

    async def send(*_: Any, **__: Any) -> Any:
        sending.set()
        try:
            await asyncio.Event().wait()
        finally:
            steps.append("send given up")

    async def watch_owner(*_: Any) -> None:
        try:
            await asyncio.Event().wait()
        finally:  # the first thing that the exit cancels
            turns = services[0].turns
            ending = turns.runtime.turn_deps.running_turns._shutting_down
            steps.append(f"cancelling {turns._pass._frozen} {ending}")

    async def closing(*given: Callable[[], Awaitable[None]]) -> None:
        turns = services[0].turns
        assert turns._pass_loop is not None and turns._pass_loop.done()
        steps.append(f"closing {turns._pass.closed}")
        await cleanup(*given)

    async def main_loop(server: uvicorn.Server) -> None:
        async with hang_limit("the notice"):
            await sending.wait()
        if how == "serving error":
            for each in server.servers:
                each.close()
            raise OSError("the socket is gone")
        for _ in range(2):
            server.handle_exit(signal.SIGINT, None)

    async def on_loopback(server: uvicorn.Server) -> None:
        await serve(server, sockets=[listening])

    monkeypatch.setattr(entrypoint, "create_teams_http_service", created)
    monkeypatch.setattr(entrypoint, "stop_on_owner_loss", watch_owner)
    monkeypatch.setattr(TimedSender, "send", send)
    monkeypatch.setattr(runtime_module, "finish_cleanup", closing)
    monkeypatch.setattr(uvicorn.Server, "serve", on_loopback)
    monkeypatch.setattr(uvicorn.Server, "main_loop", main_loop)
    build = functools.partial(
        build_runtime,
        make_engine=lambda *_, **__: sibling_nullpool_engine(db_nullpool_engine),
    )
    fails = pytest.raises(OSError) if how == "serving error" else contextlib.nullcontext()
    with (
        patch.object(app_module, "PASS_CLOSE_S", 0.2),
        socket.create_server(("127.0.0.1", 0)) as listening,
        fails,
    ):
        async with hang_limit("the process to end"):
            await main(build=build, client=build_teams_client(teams_api_fake))
    assert steps == ["cancelling True True", "send given up", "closing True"]
    assert await message_rows(sessions) == {owed.activity_id: Row("failed", False, True)}, (
        "still owed, to the next process"
    )


@pytest.mark.parametrize(
    ("why", "limits"),
    [
        ("a signal", [200]),
        ("a taken port", [200]),
        ("no server", [200]),
        ("a lost key", [100]),
        ("a key lost as the providers load", [100]),
        ("a key lost as the clients close", [200, 100]),
        ("no owner key", [100]),
        ("no defaults", [100]),
    ],
)
async def test_a_process_whose_engines_never_close_still_ends(
    teams_process_env: None,
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    stub_bot_token: None,
    teams_api_fake: TeamsApiFake,
    why: str,
    limits: list[float],
) -> None:
    """It ends by itself, with the exit code or the error that it was ending with. The last
    resort counts from the first sign of the stop, also in a start that fails. From a loss on it
    is never more than 100 s, whatever the process is doing."""
    monkeypatch.chdir(tmp_path)  # no .env
    stops: list[float] = []
    at_once: list[bool] = []
    clients_closed: list[bool] = []
    close_client = httpx.AsyncClient.aclose

    begun = asyncio.Event()
    to_thread = asyncio.to_thread

    async def lose_the_key() -> None:
        async with db_nullpool_engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE message_workers "
                    "SET last_seen_at = clock_timestamp() - interval '141 seconds'"
                )
            )

    async def until_limited() -> None:
        begun.clear()
        await lose_the_key()
        async with hang_limit("the loss to limit the process"):
            await begun.wait()

    async def closing(closed: httpx.AsyncClient) -> None:
        clients_closed.append(len(stops) > 0)
        if why == "a key lost as the clients close" and len(clients_closed) == 1:
            await until_limited()
        await close_client(closed)

    async def thread(work: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        if work is import_channel_runtimes and why == "a key lost as the providers load":
            await until_limited()
            return None
        return await to_thread(work, *args, **kwargs)

    def stop_began(after_s: float, _: object) -> None:
        begun.set()
        stops.append(after_s)
        at_once.append("teams.owner-loss" in {task.get_name() for task in asyncio.all_tasks()})

    def no_server(*_: object, **__: object) -> None:
        raise RuntimeError("no server")

    async def serve(server: uvicorn.Server) -> None:
        if why == "a taken port":
            raise OSError("port taken")
        if why in ("a signal", "a key lost as the clients close"):
            server.handle_exit(signal.SIGTERM, None)
            await asyncio.sleep(0)
            assert stops == [200], "from the signal on, not from the end of the drain"
            return
        await lose_the_key()

        async def told_to_stop() -> bool:
            return server.should_exit

        assert await eventually(told_to_stop)

    def make(*_: object, role: str, **__: object) -> AsyncEngine:
        made = sibling_nullpool_engine(db_nullpool_engine)
        if why == "no owner key" and role == "advisory_lock":

            def refuse(*_: object) -> None:
                raise ConnectionRefusedError("no owner key")

            event.listen(made.sync_engine, "do_connect", refuse)
        return made

    monkeypatch.setattr(entrypoint, "configure_logging", MagicMock())  # global to the test run
    monkeypatch.setattr(uvicorn.Server, "serve", serve)
    monkeypatch.setattr(httpx.AsyncClient, "aclose", closing)
    monkeypatch.setattr(asyncio, "to_thread", thread)
    if why == "no defaults":  # before anything is there to close
        (tmp_path / "config.yaml").write_text("no: defaults")
        monkeypatch.setenv("DAIMON_DEFAULTS_ROOT", str(tmp_path))
    elif why == "no server":
        monkeypatch.setattr(uvicorn.Config, "__init__", no_server)
    build = functools.partial(
        build_runtime,
        make_engine=make,
        hold_key=functools.partial(hold_owner_key, interval_s=0.01),
    )
    ends: dict[str, Any] = {
        "a signal": contextlib.nullcontext(),
        "a taken port": pytest.raises(OSError, match="port taken"),
        "no server": pytest.raises(RuntimeError, match="no server"),
        "a lost key": pytest.raises(SystemExit, match="1"),
        "a key lost as the providers load": pytest.raises(SystemExit, match="1"),
        "a key lost as the clients close": pytest.raises(SystemExit, match="1"),
        "no owner key": pytest.raises(ConnectionRefusedError, match="no owner key"),
        "no defaults": pytest.raises(DefaultsError),
    }
    process = main(
        build=build,
        client=build_teams_client(teams_api_fake),
        hard_exit=HardExit(pytest.fail, later=stop_began),
    )
    with ends[why]:
        await ends_without_its_engines(
            process, engines=0 if why == "no defaults" else 2, limits=stops
        )
    assert stops == limits and all(clients_closed)
    assert bool(clients_closed) is (why not in ("no owner key", "no defaults"))
    if why in ("a signal", "a taken port", "a lost key"):
        assert at_once == [True], "before anything is cancelled or waited for"
