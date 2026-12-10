"""The booted demo's path, as processes: the stand-in served by `python -m
daimon.testing.discord_standin`, and the launcher copying it into the store with its made-up
credential while a deployment token is set in its environment; its long-running mode, which
is the service's; and the launcher's short lease, which frees a killed worker's source in a
fraction of a second."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import sys
from datetime import timedelta

import httpx
import pytest
from daimon.testing.copy_env import SETTINGS
from daimon.testing.data_world import DataDb
from daimon.testing.discord_copy import END, discord_env
from daimon.testing.discord_standin.app import ControlOut
from daimon.testing.discord_standin.launcher import (
    STANDIN_TOKEN,
    NotForStandIn,
    ToStandIn,
    standin_worker,
)

SECRET = "configured-bot-token-for-this-test"
ROOM = "201"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
        return port


async def _control(base: str) -> ControlOut:
    async with httpx.AsyncClient() as client:
        got = await client.post(f"{base}/control", content=b"{}")
    return ControlOut.model_validate_json(got.content)


async def _until_up(base: str, server: asyncio.subprocess.Process) -> None:
    for _ in range(400):
        if server.returncode is not None:
            raise AssertionError("the stand-in exited")
        try:
            _ = await _control(base)
            return
        except httpx.TransportError:
            await asyncio.sleep(0.05)
    raise AssertionError("the stand-in never answered")


async def test_the_stand_in_launcher_sends_only_its_made_up_credential(
    data_db: DataDb,
) -> None:
    """The launcher, as its own process with a deployment token in its environment, copies
    the stand-in (its own process too) sending only its made-up credential. Its transport
    refuses, before sending, another credential or a host but Discord's. One room of one day:
    the processes are what is tested, not the copy."""
    async with discord_env(data_db, days=1, per_day=1, rooms=[ROOM]) as env:
        port = _free_port()
        base = f"http://127.0.0.1:{port}"
        args = ["--host", "127.0.0.1", "--end", END.isoformat(), "--days", "1", "--per-day", "1"]
        args += ["--rooms", ROOM]
        server = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "daimon.testing.discord_standin", str(port), *args
        )
        launcher: asyncio.subprocess.Process | None = None
        try:
            await _until_up(base, server)
            store_url = env.app.url.render_as_string(hide_password=False)
            launcher = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "daimon.testing.discord_standin.launcher",
                store_url,
                base,
                "--once",
                "--lease",
                "30",
                env={**os.environ, "DAIMON_DISCORD__BOT_TOKEN": SECRET},
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            out, _ = await asyncio.wait_for(launcher.communicate(), timeout=120)
            assert launcher.returncode == 0, out.decode()
            seen = await _control(base)
        finally:
            for process in (launcher, server):
                if process is not None and process.returncode is None:
                    process.kill()
                    _ = await process.wait()
        assert seen.credentials == [f"Bot {STANDIN_TOKEN}"]
        assert SECRET not in out.decode()
        assert await env.stored() == env.server.expected(), out.decode()
        to = ToStandIn(base)
        async with httpx.AsyncClient(transport=to) as client:
            for url, credential in (
                ("https://discord.com/api/v10/users/@me", SECRET),
                ("https://example.org/api/v10/users/@me", STANDIN_TOKEN),
            ):
                with pytest.raises(NotForStandIn):
                    _ = await client.get(url, headers={"Authorization": f"Bot {credential}"})


async def _started(launcher: asyncio.subprocess.Process) -> str:
    """The worker's name, from the line the service logs as it starts."""
    assert launcher.stdout is not None
    while line := await launcher.stdout.readline():
        if line.startswith(b"{") and (got := json.loads(line))["event"] == "data.worker.started":
            return str(got["name"])
    raise AssertionError("the launcher ended before its worker started")


async def test_the_launcher_runs_the_worker_as_the_service_does(data_db: DataDb) -> None:
    """Without `--once` the launcher's worker is the service: it reports its heartbeat, and
    SIGTERM stops it as the service stops. The stand-in is not there; that is not tested."""
    async with discord_env(data_db, days=1, per_day=1, rooms=[ROOM]) as env:
        store_url = env.app.url.render_as_string(hide_password=False)
        nobody = f"http://127.0.0.1:{_free_port()}"
        launcher = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "daimon.testing.discord_standin.launcher", store_url, nobody,
            "--every", "0.2", stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
        )  # fmt: skip
        try:
            name = await asyncio.wait_for(_started(launcher), 30)
            beats = "SELECT count(*) FROM data.worker_beats WHERE worker = :w"
            for _ in range(100):
                if await env.value(beats, w=name):
                    break
                await asyncio.sleep(0.05)
            else:
                raise AssertionError("the launcher's worker never reported")
            launcher.send_signal(signal.SIGTERM)
            out, _ = await asyncio.wait_for(launcher.communicate(), 30)
        finally:
            if launcher.returncode is None:
                launcher.kill()
                _ = await launcher.wait()
        assert launcher.returncode == 0, out.decode()
        assert b'"event": "data.worker.stopped"' in out


async def test_a_short_lease_frees_a_killed_workers_source_within_it(data_db: DataDb) -> None:
    """A worker the launcher made with a short lease takes the source and dies holding it:
    another worker takes the source once that lease has lapsed, not the product's ten
    minutes later."""
    short = timedelta(seconds=0.3)
    async with discord_env(data_db, days=1, per_day=1, rooms=[ROOM]) as env:
        dead, other = (
            standin_worker(env.app, "http://standin", settings=SETTINGS, lease_for=short)
            for _ in range(2)
        )
        source = env.lease_source()
        assert await dead.store.take(env.tenant, source, "dead") is not None
        assert await other.store.take(env.tenant, source, "other") is None, "still held"
        await asyncio.sleep(short.total_seconds() + 0.1)
        assert await other.store.take(env.tenant, source, "other") is not None
