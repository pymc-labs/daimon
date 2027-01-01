"""``__main__``: the adapter only boots when Teams settings exist, and stops cleanly."""

from __future__ import annotations

import asyncio
import functools
import logging
import os
import signal
import socket
import sys
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import uvicorn
from daimon.adapters.teams import __main__ as entrypoint
from daimon.adapters.teams import app as app_module
from daimon.adapters.teams.__main__ import (
    _Server,  # pyright: ignore[reportPrivateUsage]
    main,
)
from daimon.adapters.teams.http_service import TeamsHttpService, create_teams_http_service
from daimon.adapters.teams.runtime import build_runtime
from daimon.core import observability
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.process_owner import hold_owner_key
from daimon.testing.asgi import asgi_lifespan
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from .conftest import (
    ENTRA_TENANT_ID,
    TeamsApiFake,
    build_teams_client,
    make_message_activity,
    patched_turns,
    post_activity,
)


@pytest.fixture(autouse=True)
def teams_apps_register() -> None:
    """Not here: these processes register, or fail to, by themselves."""


@pytest.fixture(autouse=True)
def no_admission_reclaimer() -> None:
    """Not here: each process has its own connections, so the real loop runs."""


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
    exits: list[int] = []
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

        async def forced() -> bool:
            return exits == [1]

        assert await eventually(forced), "a shutdown that hangs here is cut off"

    monkeypatch.setattr(entrypoint, "create_teams_http_service", service)
    monkeypatch.setattr(entrypoint, "configure_logging", MagicMock())  # global to the test run
    monkeypatch.setattr(uvicorn.Server, "serve", serve)
    build = functools.partial(
        build_runtime,
        make_engine=lambda *_, **__: sibling_nullpool_engine(db_nullpool_engine),
        hold_key=functools.partial(
            hold_owner_key, interval_s=0.01, hard_exit_s=0, exit_process=exits.append
        ),
    )

    client = build_teams_client(teams_api_fake)
    if lost:
        with patched_turns() as turns, pytest.raises(SystemExit) as exc:
            await main(build=build, client=client)
        async with sessions() as session:
            stored = await session.execute(
                text("SELECT message_id, handled, message ->> 'text' FROM teams_message_admissions")
            )
            assert [tuple(row) for row in stored] == [("late", False, "hi")]
        assert turns == []
        assert exc.value.code == 1
        assert draining == [True], "intake ends with the loss, before uvicorn has shut down"
        assert exits == [1]
    else:
        await main(build=build, client=client)
        assert exits == []


async def test_a_stop_signal_ends_the_reclaims_while_a_request_is_still_open(
    process_logging_restored: None,
    teams_process_env: None,
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    stub_bot_token: None,
    teams_api_fake: TeamsApiFake,
) -> None:
    """uvicorn waits for the open request before the lifespan ends, and what this process
    took over meanwhile would only wait for the next one again."""
    monkeypatch.chdir(tmp_path)  # no .env
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    await provision_tenant(sessions, platform="teams", workspace_id=ENTRA_TENANT_ID)
    servers: list[uvicorn.Server] = []
    serve = uvicorn.Server.serve

    async def on_loopback(server: uvicorn.Server) -> None:
        servers.append(server)
        await serve(server, sockets=[listening])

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
    ):
        running = asyncio.create_task(main(build=build, client=build_teams_client(teams_api_fake)))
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
            for _ in range(2):  # each pass reclaims, then prunes: the second saw the row
                await insert("expired", handled=True, age=timedelta(hours=25))
                assert await eventually(pruned)
            assert not running.done(), "the request is still open"
            assert await rows() == {"left": (1, False)}, "left for the next process"
        finally:
            if client is not None:
                client.close()
            for server in servers:
                server.should_exit = True
            async with hang_limit("the process to end"):
                await running
    assert await rows() == {"left": (1, False)}
