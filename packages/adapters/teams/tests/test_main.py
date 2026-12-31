"""``__main__``: the adapter only boots when Teams settings exist, and stops cleanly."""

from __future__ import annotations

import asyncio
import functools
import signal
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import uvicorn
from daimon.adapters.teams import __main__ as entrypoint
from daimon.adapters.teams.__main__ import (
    _Server,  # pyright: ignore[reportPrivateUsage]
    main,
)
from daimon.adapters.teams.http_service import TeamsHttpService, create_teams_http_service
from daimon.adapters.teams.runtime import build_runtime
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.process_owner import hold_owner_key
from daimon.testing.asgi import asgi_lifespan
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.eventually import eventually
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
        services.append(
            create_teams_http_service(**given, client=build_teams_client(teams_api_fake))
        )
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

    if lost:
        with patched_turns() as turns, pytest.raises(SystemExit) as exc:
            await main(build=build)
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
        await main(build=build)
        assert exits == []
