"""Egress proxy: which destinations a conversation container can reach, decided on the address
the proxy resolved and then connected to. A stub resolver and a connector that leads to a local
Unix socket stand in for DNS and the network."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from ipaddress import IPv4Address, IPv6Address, ip_address
from pathlib import Path

import pytest
from daimon_harness import pool_egress
from daimon_harness.pool_egress import (
    _Refused,  # pyright: ignore[reportPrivateUsage]
    _request,  # pyright: ignore[reportPrivateUsage]
    allowlist,
    permitted,
    serve_egress,
)
from hypothesis import given
from hypothesis import strategies as st

UPSTREAM_REPLY = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
PUBLIC = "93.184.216.34"

# (address, reachable, why): worked out from the IANA special-purpose registries, not the code.
ADDRESSES = [
    (PUBLIC, True, "public IPv4"),
    ("2606:4700::1111", True, "public IPv6"),
    ("10.0.0.1", False, "private"),
    ("172.16.0.1", False, "private"),
    ("172.18.0.2", False, "a Compose network"),
    ("192.168.1.1", False, "private"),
    ("127.0.0.1", False, "loopback"),
    ("0.0.0.0", False, "this host"),
    ("169.254.169.254", False, "link-local cloud metadata"),
    ("100.64.0.1", False, "shared address space"),
    ("192.0.2.1", False, "documentation"),
    ("198.18.0.1", False, "benchmarking"),
    ("224.0.0.251", False, "multicast"),
    ("255.255.255.255", False, "broadcast"),
    ("::1", False, "IPv6 loopback"),
    ("::", False, "unspecified"),
    ("fe80::1", False, "IPv6 link-local"),
    ("fc00::1", False, "unique local"),
    ("fd00:ec2::254", False, "unique local cloud metadata"),
    ("ff02::1", False, "link-local multicast"),
    ("ff0e::1", False, "global multicast"),
    ("::ffff:127.0.0.1", False, "IPv4-mapped loopback"),
    ("::ffff:169.254.169.254", False, "IPv4-mapped metadata"),
    ("::ffff:10.0.0.1", False, "IPv4-mapped private"),
    (f"::ffff:{PUBLIC}", True, "IPv4-mapped public"),
    ("::127.0.0.1", False, "IPv4-compatible loopback"),
    ("::169.254.169.254", False, "IPv4-compatible metadata"),
    ("64:ff9b::a9fe:a9fe", False, "NAT64 of metadata"),
    ("64:ff9b::7f00:1", False, "NAT64 of loopback"),
    ("64:ff9b::5db8:d822", True, "NAT64 of a public address"),
    ("2002:7f00:1::", False, "6to4 of loopback"),
    ("2002:a9fe:a9fe::", False, "6to4 of metadata"),
    ("2001::1", False, "Teredo"),
]


@pytest.mark.parametrize(("address", "reachable", "why"), ADDRESSES)
def test_public_addresses_on_443_are_permitted_and_nothing_else(
    address: str, reachable: bool, why: str
) -> None:
    resolved = [ip_address(address)]
    assert permitted("example.com", 443, resolved, frozenset()) is reachable, why


def test_only_ports_80_and_443_without_the_allowlist() -> None:
    resolved = [ip_address(PUBLIC)]
    allowed = {
        port
        for port in (22, 25, 80, 443, 3128, 8080, 8443)
        if permitted("a.example", port, resolved, frozenset())
    }
    assert allowed == {80, 443}, "a public host is reachable on 80 and 443 only"


def test_one_private_answer_refuses_the_whole_name() -> None:
    resolved = [ip_address(PUBLIC), ip_address("10.0.0.1")]
    assert not permitted("a.example", 443, resolved, frozenset()), "every address must be public"
    assert not permitted("a.example", 443, [], frozenset()), "a name with no address is refused"


def test_allowlist_matches_exact_host_and_port_only() -> None:
    allow = allowlist(" mcp:8765, [fd00::5]:9000 ,MCP2:80")
    assert allow == {("mcp", 8765), ("fd00::5", 9000), ("mcp2", 80)}, "hosts are lowercased"
    internal = [ip_address("172.18.0.5")]
    assert permitted("mcp", 8765, internal, allow), "an allowlisted pair skips the address check"
    assert not permitted("mcp", 8766, internal, allow), "another port is checked as usual"
    assert not permitted("mcp.", 8765, internal, allow), "another spelling is checked as usual"
    assert allowlist("") == frozenset(), "no allowlist by default"


@pytest.mark.parametrize("entry", ["mcp", "mcp:", "mcp:http", "user@mcp:80", "mcp:80/x", ":80"])
def test_allowlist_refuses_an_entry_that_is_not_host_and_port(entry: str) -> None:
    with pytest.raises(ValueError, match="HARNESS_POOL_EGRESS_ALLOW"):
        allowlist(entry)


@given(st.binary(max_size=300))
def test_any_request_head_parses_or_is_refused(head: bytes) -> None:
    """Whatever a container sends, the parser answers a destination or one refusal, and a
    forwarded head never carries a proxy credential."""
    try:
        _, upstream = _request(head + b"\r\n\r\n")
    except _Refused:
        return
    assert upstream is None or b"\r\nproxy-" not in upstream.lower(), "Proxy-* headers dropped"


@dataclass
class Egress:
    path: Path
    resolved: list[str] = field(default_factory=list[str])
    connected: list[tuple[str, int]] = field(default_factory=list[tuple[str, int]])
    received: list[bytes] = field(default_factory=list[bytes])

    async def exchange(self, data: bytes) -> bytes:
        """Send `data`, close the sending side, and return everything the proxy answers."""
        reader, writer = await asyncio.open_unix_connection(self.path)
        writer.write(data)
        writer.write_eof()
        answer = await reader.read()
        writer.close()
        return answer


type Start = Callable[..., Awaitable[Egress]]


@pytest.fixture
async def start(tmp_path: Path) -> AsyncIterator[Start]:
    servers: list[asyncio.Server] = []

    async def run(
        names: dict[str, list[list[str]]] | None = None,
        allow: frozenset[tuple[str, int]] = frozenset(),
        limit: int = 64,
    ) -> Egress:
        egress = Egress(tmp_path / "e.sock")
        answers = names or {}

        async def upstream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            egress.received.append(await reader.read())
            writer.write(UPSTREAM_REPLY)
            await writer.drain()
            writer.close()

        async def resolve(host: str, port: int) -> list[IPv4Address | IPv6Address]:
            egress.resolved.append(host)
            if host in answers:  # each call takes the next answer; the last one repeats
                queue = answers[host]
                return [ip_address(item) for item in (queue.pop(0) if len(queue) > 1 else queue[0])]
            try:
                return [ip_address(host)]
            except ValueError:
                raise OSError("name not known") from None

        async def connect(
            host: str, port: int
        ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
            egress.connected.append((host, port))
            return await asyncio.open_unix_connection(tmp_path / "u.sock")

        servers.append(await asyncio.start_unix_server(upstream, tmp_path / "u.sock"))
        servers.append(
            await serve_egress(egress.path, allow, limit=limit, resolve=resolve, connect=connect)
        )
        return egress

    yield run
    for server in servers:
        server.close()


async def test_connect_tunnels_to_the_checked_address(start: Start) -> None:
    egress = await start({"api.example": [[PUBLIC]]})
    answer = await egress.exchange(
        b"CONNECT api.example:443 HTTP/1.1\r\nHost: api.example\r\n\r\nhello"
    )
    assert answer == b"HTTP/1.1 200 Connection established\r\n\r\n" + UPSTREAM_REPLY, (
        "tunnel opened"
    )
    assert egress.connected == [(PUBLIC, 443)], "connects to the address it checked, not the name"
    assert egress.received == [b"hello"], "the tunnel carries the client's bytes unchanged"


async def test_rebinding_cannot_reach_a_private_address(start: Start) -> None:
    egress = await start({"rebind.example": [[PUBLIC], ["127.0.0.1"]]})
    first = await egress.exchange(b"CONNECT rebind.example:443 HTTP/1.1\r\n\r\n")
    second = await egress.exchange(b"CONNECT rebind.example:443 HTTP/1.1\r\n\r\n")
    assert first.startswith(b"HTTP/1.1 200"), "the public answer is reachable"
    assert second.startswith(b"HTTP/1.1 403"), "the rebound private answer is refused"
    assert egress.resolved == ["rebind.example"] * 2, "one resolution per request"
    assert egress.connected == [(PUBLIC, 443)], "only the checked public address was dialled"


async def test_disguised_forms_are_refused_and_mapped_public_dials_ipv4(start: Start) -> None:
    egress = await start({"mixed.example": [[PUBLIC, "::ffff:169.254.169.254"]]})
    for target in (
        b"[::ffff:7f00:1]:443",
        b"[::169.254.169.254]:80",
        b"mixed.example:443",
        b"2130706433:80",
    ):
        answer = await egress.exchange(b"CONNECT " + target + b" HTTP/1.1\r\n\r\n")
        assert answer.startswith((b"HTTP/1.1 403", b"HTTP/1.1 502")), target
    answer = await egress.exchange(f"CONNECT [::ffff:{PUBLIC}]:443 HTTP/1.1\r\n\r\n".encode())
    assert answer.startswith(b"HTTP/1.1 200"), "a mapped public address is reachable"
    assert egress.connected == [(PUBLIC, 443)], "and is dialled as the IPv4 address it carries"


async def test_other_ports_are_refused_before_any_lookup(start: Start) -> None:
    egress = await start({"api.example": [[PUBLIC]]})
    answer = await egress.exchange(b"CONNECT api.example:22 HTTP/1.1\r\n\r\n")
    assert answer.startswith(b"HTTP/1.1 403"), "port 22 is refused"
    assert egress.resolved == [] and egress.connected == [], "nothing was looked up or dialled"


async def test_allowlisted_pair_reaches_an_internal_address(start: Start) -> None:
    egress = await start({"mcp": [["172.18.0.5"]]}, allow=allowlist("mcp:8765"))
    request = b"POST http://mcp:8765/mcp HTTP/1.1\r\nHost: mcp:8765\r\n\r\n"
    assert (await egress.exchange(request)) == UPSTREAM_REPLY, "the allowlisted pair is reached"
    assert (await egress.exchange(b"CONNECT mcp:8766 HTTP/1.1\r\n\r\n")).startswith(b"HTTP/1.1 403")
    assert egress.connected == [("172.18.0.5", 8765)], "only the allowlisted port was dialled"


async def test_absolute_form_is_sent_in_origin_form_without_proxy_headers(start: Start) -> None:
    egress = await start({"api.example": [[PUBLIC]]})
    request = (
        b"POST http://api.example/v1/items?page=2 HTTP/1.1\r\nHost: api.example\r\n"
        b"Authorization: Bearer client-own\r\nProxy-Authorization: Basic eA==\r\n"
        b"Proxy-Connection: keep-alive\r\nConnection: keep-alive\r\nKeep-Alive: 5\r\n"
        b"Content-Length: 4\r\n\r\nbody"
    )
    assert (await egress.exchange(request)) == UPSTREAM_REPLY, "the upstream reply is relayed"
    assert egress.connected == [(PUBLIC, 80)], "default port 80, dialled by address"
    assert egress.received == [
        b"POST /v1/items?page=2 HTTP/1.1\r\nHost: api.example\r\n"
        b"Authorization: Bearer client-own\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbody"
    ], "only hop-by-hop and proxy headers are removed; nothing is added but Connection: close"


async def test_a_header_never_widens_the_destination(start: Start) -> None:
    egress = await start({"api.example": [[PUBLIC]]})
    for request in (
        b"GET http://10.0.0.1/ HTTP/1.1\r\nHost: api.example\r\n\r\n",
        b"CONNECT 169.254.169.254:80 HTTP/1.1\r\nHost: api.example:80\r\n\r\n",
        b"GET / HTTP/1.1\r\nHost: api.example\r\n\r\n",
        b"GET https://api.example/ HTTP/1.1\r\n\r\n",
    ):
        assert not (await egress.exchange(request)).startswith(b"HTTP/1.1 200"), request
    assert "api.example" not in egress.resolved, "the Host header is never looked up"
    assert egress.connected == [], "nothing was dialled"


async def test_logs_hold_no_query_header_value_or_body(
    start: Start, caplog: pytest.LogCaptureFixture
) -> None:
    egress = await start({"api.example": [[PUBLIC]], "inner.example": [["10.1.2.3"]]})
    caplog.set_level(logging.DEBUG)
    for host in (b"api.example", b"inner.example"):
        await egress.exchange(
            b"POST http://" + host + b"/p?token=query-secret HTTP/1.1\r\nHost: x\r\n"
            b"Authorization: Bearer header-secret\r\nContent-Length: 11\r\n\r\nbody-secret"
        )
    assert "egress.refused" in caplog.text, "the refusal is logged"
    for secret in ("query-secret", "header-secret", "body-secret"):
        assert secret not in caplog.text, f"{secret} must not be logged"


async def test_connections_over_the_limit_are_refused_until_one_closes(start: Start) -> None:
    egress = await start({"api.example": [[PUBLIC]]}, limit=1)
    reader, held = await asyncio.open_unix_connection(egress.path)
    held.write(b"CONNECT api.example:443 HTTP/1.1\r\n\r\n")
    assert (await reader.readline()).startswith(b"HTTP/1.1 200")
    refused = await egress.exchange(b"CONNECT api.example:443 HTTP/1.1\r\n\r\n")
    assert refused.startswith(b"HTTP/1.1 503"), "the manager's descriptors are bounded"
    held.write_eof()
    await reader.read()
    held.close()
    answer = await egress.exchange(b"CONNECT api.example:443 HTTP/1.1\r\n\r\n")
    assert answer.startswith(b"HTTP/1.1 200"), "a closed connection frees its place"


async def test_a_tunnel_quiet_both_ways_is_closed(
    start: Start, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pool_egress, "IDLE_TIMEOUT_S", 0.1)
    egress = await start({"api.example": [[PUBLIC]]})
    reader, writer = await asyncio.open_unix_connection(egress.path)
    writer.write(b"CONNECT api.example:443 HTTP/1.1\r\n\r\n")
    answer = await asyncio.wait_for(reader.read(), 5)
    assert answer.startswith(b"HTTP/1.1 200"), "opened, then closed once idle"
    writer.close()


async def test_an_unknown_name_is_refused_as_a_private_one(start: Start) -> None:
    """The host's DNS may know internal names: no answer tells a container which exist."""
    egress = await start({"internal.example": [["10.0.0.7"]]})
    private = await egress.exchange(b"CONNECT internal.example:443 HTTP/1.1\r\n\r\n")
    unknown = await egress.exchange(b"CONNECT missing.example:443 HTTP/1.1\r\n\r\n")
    assert private == unknown and private.startswith(b"HTTP/1.1 403")
