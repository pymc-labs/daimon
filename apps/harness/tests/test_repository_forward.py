"""Repository forwarder: git in the tool home reaches a granted repository with its token added
by the service, and nothing else gets the token. A connector to a local server stands in for
TLS to the repository host."""

from __future__ import annotations

import asyncio
import base64
import json
import subprocess
from pathlib import Path

import pytest
from daimon_harness.repository_forward import RepositoryForwarder, open_upstream
from daimon_harness.workspace_exec import Checkout, Payload, prepare
from hypothesis import given
from hypothesis import strategies as st

TOKEN = "ghs_token7f3a9c2e"
URL = "https://git.example/owner/name"
SIGNED = b"Authorization: Basic " + base64.b64encode(f"x-access-token:{TOKEN}".encode())
LOOPBACK = ("127.0.0.1", 40000)


async def granted(forwarder: RepositoryForwarder) -> str:
    """The capability path git uses for `URL`."""
    base = (await forwarder.grant("turn-1", {URL + ".git": TOKEN}))[URL + ".git"]
    return "/" + base.rsplit("/", 1)[1]


def head(target: str) -> bytes:
    return f"GET {target} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Basic own\r\n\r\n".encode()


# (path after the capability, upstream path, token added): git's own paths only.
REQUESTS = [
    ("/info/refs?service=git-upload-pack", "/owner/name/info/refs?service=git-upload-pack", True),
    (".git/git-upload-pack", "/owner/name.git/git-upload-pack", True),
    ("/git-receive-pack", "/owner/name/git-receive-pack", True),
    ("/objects/ab/cdef0123", "/owner/name/objects/ab/cdef0123", True),
    ("2/info/refs", "/owner/name2/info/refs", False),  # another repository, same prefix
    ("-docs.git/info/refs", "/owner/name-docs.git/info/refs", False),
    ("/../other/info/refs", "/owner/name/../other/info/refs", False),
    ("/objects/../../other/info/refs", "/owner/name/objects/../../other/info/refs", False),
    ("/settings", "/owner/name/settings", False),
]


@pytest.mark.parametrize(("rest", "upstream", "signed"), REQUESTS)
async def test_only_gits_paths_under_the_granted_repository_carry_the_token(
    rest: str, upstream: str, signed: bool
) -> None:
    forwarder = RepositoryForwarder()
    try:
        rewritten = forwarder.rewrite(head(await granted(forwarder) + rest), LOOPBACK)
    finally:
        forwarder.close()
    assert rewritten is not None
    host, port, data = rewritten
    assert (host, port) == ("git.example", 443), "only the granted host"
    assert data.startswith(f"GET {upstream} HTTP/1.1\r\n".encode())
    assert b"Host: git.example\r\n" in data and b"Connection: close\r\n" in data
    assert (SIGNED in data) is signed
    assert (b"Basic own" in data) is not signed, "the client's own header only where unsigned"


async def test_unknown_revoked_or_outside_requests_are_refused() -> None:
    forwarder = RepositoryForwarder()
    try:
        path = await granted(forwarder)
        assert forwarder.server is not None
        bound = {socket.getsockname()[0] for socket in forwarder.server.sockets}
        assert bound == {"127.0.0.1"}, "only the loopback can connect"
        assert forwarder.rewrite(head(path + "/info/refs"), ("10.0.0.5", 1)) is None
        assert forwarder.rewrite(head("/" + "0" * 32 + "/info/refs"), LOOPBACK) is None
        assert forwarder.rewrite(head(path[:-1] + "/info/refs"), LOOPBACK) is None
        # A bare LF in a kept header would end the head at an upstream that accepts it, and the
        # token added after it would go with a second request to a path that is not git's.
        smuggled = head(path + "/info/refs").replace(
            b"Host: 127.0.0.1\r\n", b"X: a\n\nGET /owner/other HTTP/1.1\nX: b\r\n"
        )
        assert forwarder.rewrite(smuggled, LOOPBACK) is None, "a bare LF is refused"
        for byte in (b"\r", b"\n", b"\t", b"\x00", b"\x7f", b"\xe9"):
            bad = head(path + "/info/refs").replace(b"Basic own", b"Basic own" + byte)
            assert forwarder.rewrite(bad, LOOPBACK) is None, f"{byte!r} in a header is refused"
        forwarder.revoke("turn-1")
        assert forwarder.rewrite(head(path + "/info/refs"), LOOPBACK) is None
    finally:
        forwarder.close()


@given(st.binary(max_size=300))
def test_any_request_head_is_rewritten_refused_or_rejected(data: bytes) -> None:
    forwarder = RepositoryForwarder()
    forwarder.grants["0" * 32] = ("turn-1", URL, TOKEN)
    try:
        forwarder.rewrite(data + b"\r\n\r\n", LOOPBACK)
    except ValueError:
        return


async def test_git_clones_a_granted_repository_through_the_forwarder_and_keeps_no_token(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The setup's own git configuration sends a clone through the forwarder, past the tools'
    proxy, and the token is in no file of the tool home."""
    origin = tmp_path / "origin.git"
    source = tmp_path / "source"
    subprocess.run(["git", "init", "-q", "-b", "main", str(source)], check=True)
    (source / "README").write_text("granted")
    identity = ["-c", "user.name=test", "-c", "user.email=test@example.com"]
    subprocess.run(["git", "-C", str(source), "add", "README"], check=True)
    subprocess.run(["git", "-C", str(source), *identity, "commit", "-qm", "first"], check=True)
    subprocess.run(["git", "clone", "-q", "--bare", str(source), str(origin)], check=True)
    subprocess.run(["git", "-C", str(origin), "update-server-info"], check=True)

    async def upstream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """A repository host that answers git's plain HTTP only with the token."""
        request = await reader.readuntil(b"\r\n\r\n")
        path = request.split(b" ")[1].decode().partition("?")[0].removeprefix("/owner/name")
        file = origin / path.lstrip("/")
        if SIGNED not in request:
            writer.write(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n")
        elif file.is_file():
            body = file.read_bytes()
            writer.write(f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body)
        else:
            writer.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(upstream, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    forwarder = RepositoryForwarder(lambda host, _: asyncio.open_connection("127.0.0.1", port))
    work = tmp_path / "work"
    work.mkdir()
    for name, value in (("HOME", str(work)), ("GIT_CONFIG_NOSYSTEM", "1")):
        monkeypatch.setenv(name, value)
    for name in ("http_proxy", "HTTP_PROXY"):  # a proxy that refuses everything
        monkeypatch.setenv(name, "http://127.0.0.1:9")
    checkout: Checkout = {"url": URL, "path": "owner/name", "ref": None}
    try:
        async with server:
            forward = await forwarder.grant("turn-1", {URL: TOKEN})
            payload: Payload = {"files": [], "forward": forward, "repositories": [checkout]}
            reply = await asyncio.to_thread(prepare, work, payload)
    finally:
        forwarder.close()
    assert reply["failed"] == [] and (work / "owner/name/README").read_text() == "granted"
    leaks = [
        path for path in work.rglob("*") if path.is_file() and TOKEN.encode() in path.read_bytes()
    ]
    assert not leaks, leaks
    assert not (work / ".git-credentials").exists()


async def test_the_forwarder_reaches_the_host_through_the_tools_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pool container's only way out is its proxy; a refusal there fails the connection."""
    asked: list[bytes] = []

    async def proxy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        asked.append(await reader.readuntil(b"\r\n\r\n"))
        writer.write(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(proxy, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    monkeypatch.setenv("HARNESS_TOOL_ENV", json.dumps({"HTTPS_PROXY": f"http://127.0.0.1:{port}"}))
    async with server:
        with pytest.raises(OSError):
            await open_upstream("git.example", 443)
    assert asked and asked[0].startswith(b"CONNECT git.example:443 HTTP/1.1\r\n")
