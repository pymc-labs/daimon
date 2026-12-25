"""Hooks a pool manager relies on: Unix socket listen, `pool` entry, busy flag, egress forwarder."""

from __future__ import annotations

import asyncio
import sys
import types
from collections.abc import AsyncIterator
from functools import partial
from pathlib import Path

import httpx
import pytest
import uvicorn
from daimon_harness.__main__ import listen_options, main
from daimon_harness.egress_forward import BUSY, NOT_ALLOWED, Admits, forward_loopback
from daimon_harness.pool_egress import reaches
from daimon_harness.service import create_app

from .conftest import FakeModelAdapter, serve_harness, turn

JSON = {"Accept": "application/json"}


def test_listen_options() -> None:
    assert listen_options("unix:/run/x/harness.sock") == {"uds": "/run/x/harness.sock"}
    assert listen_options("0.0.0.0:8088") == {"host": "0.0.0.0", "port": 8088}
    for bad in ("unix:", "8088", "host:", "host:port"):
        with pytest.raises(ValueError):
            listen_options(bad)


def test_pool_argument_runs_the_manager_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    fake = types.ModuleType("daimon_harness.pool")
    fake.main = lambda: calls.append("pool")  # pyright: ignore[reportAttributeAccessIssue]
    monkeypatch.setitem(sys.modules, "daimon_harness.pool", fake)
    main(["pool"])
    assert calls == ["pool"]
    with pytest.raises(SystemExit):
        main(["other"])


async def test_serves_on_a_unix_socket(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = create_app(home=tmp_path / "home", token="t", adapter=FakeModelAdapter())
    path = tmp_path / "harness.sock"
    server = uvicorn.Server(
        uvicorn.Config(app, log_level="error", **listen_options(f"unix:{path}"))
    )
    task = asyncio.create_task(server.serve())
    try:
        async with asyncio.timeout(10):
            while not server.started:
                if task.done():
                    await task
                await asyncio.sleep(0.01)
        async with httpx.AsyncClient(
            transport=httpx.AsyncHTTPTransport(uds=str(path)), base_url="http://harness"
        ) as client:
            assert (await client.get("/readiness")).json() == {"ready": True, "busy": False}
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, timeout=10)


@pytest.fixture
async def running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[httpx.AsyncClient]:
    monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
    async with serve_harness(tmp_path, FakeModelAdapter()) as (client, _, _):
        yield client


async def busy(client: httpx.AsyncClient) -> bool:
    return (await client.get("/readiness")).json()["busy"]


async def until(client: httpx.AsyncClient, expected: bool) -> None:
    async with asyncio.timeout(5):
        while await busy(client) != expected:
            await asyncio.sleep(0.01)


async def test_busy_while_a_turn_runs(running: httpx.AsyncClient) -> None:
    assert not await busy(running)
    assert (await running.post("/v0/turns", headers=JSON, json=turn("wait"))).status_code == 202
    await until(running, True)
    await running.post("/v0/turns/turn-1/cancel")
    await until(running, False)


async def test_a_parked_approval_is_not_busy(running: httpx.AsyncClient) -> None:
    body = turn("approval")
    body["tool_policy"] = {"write": "ask"}
    assert (await running.post("/v0/turns", headers=JSON, json=body)).status_code == 202
    async with asyncio.timeout(5):
        while True:
            events = (await running.get("/v0/sessions/session-1/events")).json()["events"]
            pending = [e for e in events if e["type"] == "requires_action"]
            if pending:
                break
            await asyncio.sleep(0.01)
    assert not await busy(running)
    decision = {"action_id": pending[0]["data"]["action_id"], "decision": "deny"}
    assert (await running.post("/v0/turns/turn-1/actions", json=decision)).status_code == 200
    await until(running, False)


async def serve_unix(path: Path, seen: list[bytes]) -> asyncio.Server:
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        while data := await reader.read(1024):
            seen.append(data)
            writer.write(data.upper())
            await writer.drain()
        writer.close()

    return await asyncio.start_unix_server(handle, path)


async def test_forwarder_pipes_to_its_one_socket(tmp_path: Path) -> None:
    seen: list[bytes] = []
    other: list[bytes] = []
    upstream = await serve_unix(tmp_path / "egress.sock", seen)
    decoy = await serve_unix(tmp_path / "other.sock", other)
    forwarder = await forward_loopback(0, tmp_path / "egress.sock")
    port = forwarder.sockets[0].getsockname()[1]
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        # Nothing a client sends can redirect the connection.
        writer.write(f"CONNECT unix:{tmp_path}/other.sock HTTP/1.1\r\n\r\n".encode())
        await writer.drain()
        assert (await reader.readexactly(7)) == b"CONNECT"
        writer.write_eof()
        assert (await reader.read()).startswith(b" UNIX:")
        writer.close()
        assert seen and not other
    finally:
        forwarder.close()
        upstream.close()
        decoy.close()


async def test_a_turns_host_list_refuses_every_other_host(tmp_path: Path) -> None:
    seen: list[bytes] = []
    upstream = await serve_unix(tmp_path / "egress.sock", seen)
    hosts: frozenset[str] | None = frozenset({"pypi.org"})

    def admits() -> Admits | None:
        return None if hosts is None else partial(reaches, hosts=hosts)

    forwarder = await forward_loopback(0, tmp_path / "egress.sock", admits=admits)
    port = forwarder.sockets[0].getsockname()[1]

    async def ask(head: str) -> bytes:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(head.encode() + b"\r\n\r\n")
        writer.write_eof()
        answer = await reader.read()
        writer.close()
        return answer

    try:
        for refused in (
            "CONNECT github.com:443 HTTP/1.1",
            "CONNECT pypi.org.evil.example:443 HTTP/1.1",
            "CONNECT pypi.org@evil.example:443 HTTP/1.1",
            "CONNECT evil.example:443 HTTP/1.1\r\nHost: pypi.org",
            "GET http://evil.example/pypi.org HTTP/1.1",
            "GET http://pypi.org/ HTTP/1.1\r\nHost: evil.example",
            "CONNECT pypi.org:80 HTTP/1.1",
            "GET / HTTP/1.1",
        ):
            assert await ask(refused) == NOT_ALLOWED, refused
        assert seen == [], "nothing of a refused request goes on"
        allowed = "CONNECT PyPI.org:443 HTTP/1.1"
        assert await ask(allowed) == allowed.upper().encode() + b"\r\n\r\n"
        hosts = None
        assert (await ask("CONNECT github.com:443 HTTP/1.1")).startswith(b"CONNECT GITHUB.COM")
    finally:
        forwarder.close()
        upstream.close()


async def test_forwarder_drops_clients_when_the_socket_is_unreachable(tmp_path: Path) -> None:
    forwarder = await forward_loopback(0, tmp_path / "missing.sock")
    port = forwarder.sockets[0].getsockname()[1]
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        assert await reader.read() == b""
        writer.close()
    finally:
        forwarder.close()


async def test_forwarder_refuses_connections_over_its_limit_until_one_closes(
    tmp_path: Path,
) -> None:
    upstream = await serve_unix(tmp_path / "egress.sock", [])
    forwarder = await forward_loopback(0, tmp_path / "egress.sock", limit=1)
    port = forwarder.sockets[0].getsockname()[1]
    try:
        _, held = await asyncio.open_connection("127.0.0.1", port)
        await asyncio.sleep(0.05)
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"CONNECT a.example:443 HTTP/1.1\r\n\r\n")
        assert await reader.read() == BUSY, "one conversation cannot hold more"
        writer.close()
        held.close()
        await asyncio.sleep(0.05)
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"ok")
        assert await reader.read(2) == b"OK", "a closed connection frees its place"
        writer.close()
    finally:
        forwarder.close()
        upstream.close()
