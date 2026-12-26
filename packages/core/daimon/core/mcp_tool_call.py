"""One bounded MCP client for unattended watch polls: `tools/list` and `tools/call`.

A poll runs with nobody watching and may carry a credential, so every request:

- goes only to the URL it was given, which must be public https
  (`assert_public_https_url`); the caller passes the registry's canonical URL;
- connects to one address resolved once and checked public, so DNS cannot
  answer differently between the check and the connection (TLS still verifies
  the certificate for the URL's host);
- never follows a redirect (a 3xx is a failure), never reads proxy settings
  from the environment and never sends a cookie back;
- refuses a compressed response before reading it, stops reading past
  `MAX_RESPONSE_BYTES` while it streams, and gives each request
  `REQUEST_TIMEOUT_S` (an attended relay call passes `INTERACTIVE_LIMITS`);
- parses JSON strictly: no NaN or Infinity, no duplicate keys.

A failure raises `McpCallError` carrying only a fixed class name. Nothing here
logs, and no error holds the token, the server's text or an HTTP exception.
"""

from __future__ import annotations

import asyncio
import ipaddress
import json
import socket
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Final, Literal, cast
from urllib.parse import urlsplit

import httpx
from daimon.core.mcp_oauth.urls import McpUrlError, assert_public_https_url
from daimon.core.mcp_rpc import sse_lines
from pydantic import JsonValue

__all__ = [
    "INTERACTIVE_LIMITS",
    "MAX_RESPONSE_BYTES",
    "REQUEST_TIMEOUT_S",
    "WATCH_LIMITS",
    "AddressRefusedError",
    "Limits",
    "McpCallError",
    "McpToolSession",
    "PinnedTransport",
    "mcp_tool_session",
    "pinned_http_client",
    "check_public_target",
    "resolve_public_address",
]

MAX_RESPONSE_BYTES: Final = 262144
REQUEST_TIMEOUT_S: Final = 10.0
MAX_CATALOGUE_PAGES: Final = 20
PROTOCOL_VERSION: Final = "2025-06-18"
MAX_SSE_MESSAGES: Final = 64


@dataclass(frozen=True, slots=True)
class Limits:
    """One session's bounds: bytes read per response and seconds per request."""

    max_response_bytes: int
    timeout_s: float


WATCH_LIMITS: Final = Limits(MAX_RESPONSE_BYTES, REQUEST_TIMEOUT_S)
# A person waits on a relayed connector call: larger replies, slower tools.
INTERACTIVE_LIMITS: Final = Limits(4 * 1024 * 1024, 60.0)

CallFailure = Literal[
    "address", "redirect", "refused", "too_large", "timeout", "transport", "protocol", "tool_error"
]

Resolver = Callable[[str, int], Awaitable[str]]


class McpCallError(Exception):
    """A poll's MCP request failed. `kind` is the only detail ever kept, plus the HTTP status of
    a `refused` answer, so a caller can tell a sign-in refusal from an outage, and a tool
    error's own text, which only a call to Daimon's own server shows."""

    def __init__(
        self, kind: CallFailure, *, status: int | None = None, text: str | None = None
    ) -> None:
        super().__init__(kind)
        self.kind: CallFailure = kind
        self.status = status
        self.text = text

    @property
    def asks_sign_in(self) -> bool:
        """Whether the server turned the caller away: a wrong key, or none where it takes one."""
        return self.kind == "refused" and self.status in (401, 403)


_NAT64 = ipaddress.IPv6Network("64:ff9b::/96")
_IPV4_COMPATIBLE = ipaddress.IPv6Network("::/96")


def _public(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(address, ipaddress.IPv6Address):
        if address in _IPV4_COMPATIBLE:
            return False  # Deprecated IPv4-compatible form, and `::` itself.
        # An IPv6 form that carries an IPv4 address is judged by that address.
        embedded = address.ipv4_mapped or address.sixtofour
        if embedded is None and address.teredo is not None:
            embedded = address.teredo[1]
        if embedded is None and address in _NAT64:
            embedded = ipaddress.IPv4Address(int(address) & 0xFFFFFFFF)
        if embedded is not None and not _public(embedded):
            return False
    return address.is_global and not address.is_multicast


async def resolve_public_address(host: str, port: int) -> str:
    """The address to connect to; every address the name resolves to must be public."""
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(
            host, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP
        )
        addresses = [ipaddress.ip_address(str(info[4][0]).split("%", 1)[0]) for info in infos]
    except (OSError, ValueError):
        raise McpCallError("address") from None
    if not addresses or not all(_public(address) for address in addresses):
        raise McpCallError("address")
    return str(addresses[0])


class AddressRefusedError(httpx.TransportError):
    """A request named a host that is not public https, or that resolves to a private address."""


class PinnedTransport(httpx.AsyncBaseTransport):
    """Sends each request to the one public address its host resolved to, first time asked.

    The check and the connection use the same address, so a name cannot answer
    public for the check and private for the connection (DNS rebinding); TLS
    and `Host` still name the URL's host. Every URL is refused unless public
    https, so a redirect target or an endpoint a remote document names is
    judged like the first URL.
    """

    def __init__(self, inner: httpx.AsyncBaseTransport | None = None, *, resolve: Resolver) -> None:
        self._inner = inner if inner is not None else httpx.AsyncHTTPTransport()
        self._resolve = resolve
        self._pinned: dict[tuple[str, int], str] = {}

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        try:
            assert_public_https_url(str(request.url), what="request URL")
        except McpUrlError:
            raise AddressRefusedError("address", request=request) from None
        if not host or not host.isascii() or request.url.userinfo:
            raise AddressRefusedError("address", request=request)
        key = (host, request.url.port or 443)
        address = self._pinned.get(key)
        if address is None:
            try:
                address = await self._resolve(*key)
            except McpCallError:
                raise AddressRefusedError("address", request=request) from None
            self._pinned[key] = address
        request.url = request.url.copy_with(host=address)
        request.extensions = {**request.extensions, "sni_hostname": host}
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()


def pinned_http_client(
    *,
    resolve: Resolver = resolve_public_address,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout: float = REQUEST_TIMEOUT_S,
) -> httpx.AsyncClient:
    """The one client for URLs a model or a remote server names: pinned, no redirects, no proxies.

    `transport` is the wire under the pinning, for tests.
    """
    return httpx.AsyncClient(
        transport=PinnedTransport(transport, resolve=resolve),
        trust_env=False,
        follow_redirects=False,
        timeout=timeout,
    )


def _refuse_constant(_: str) -> object:
    raise ValueError("non-finite number")


def _no_duplicates(pairs: list[tuple[str, object]]) -> dict[str, object]:
    out: dict[str, object] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError("duplicate key")
        out[key] = value
    return out


def strict_json(text: str) -> JsonValue:
    """Parse JSON refusing NaN, Infinity and duplicate keys; deep nesting fails too."""
    try:
        return cast(
            JsonValue,
            json.loads(text, parse_constant=_refuse_constant, object_pairs_hook=_no_duplicates),
        )
    except (ValueError, RecursionError):
        raise McpCallError("protocol") from None


def sse_data(lines: Iterable[str]) -> Iterator[str]:
    """Join each event's data lines without treating a partial frame as complete."""
    data: list[str] = []
    for line in lines:
        if not line and data:
            yield "\n".join(data)
            data = []
        elif line.startswith("data:"):
            data.append(line[5:].removeprefix(" "))


def _sse_messages(text: str) -> list[JsonValue]:
    """Parse bounded events; ordinary MCP clients also accept a final unterminated event."""
    messages: list[JsonValue] = []
    for data in sse_data([*sse_lines(text), ""]):
        if len(messages) == MAX_SSE_MESSAGES:
            raise McpCallError("too_large")
        messages.append(strict_json(data))
    return messages


async def read_bounded_response(response: httpx.Response, *, limit: int) -> bytes:
    """Refuse encoded replies before httpx can inflate them beyond the size limit."""
    if response.headers.get("content-encoding", "").strip().lower() not in ("", "identity"):
        raise McpCallError("protocol")
    body = bytearray()
    async for chunk in response.aiter_bytes():
        if len(body) + len(chunk) > limit:
            raise McpCallError("too_large")
        body.extend(chunk)
    return bytes(body)


class McpToolSession:
    """One initialised MCP session against one pinned address. Use `mcp_tool_session`."""

    def __init__(
        self,
        http: httpx.AsyncClient,
        *,
        target: str,
        token: str | None,
        max_response_bytes: int = MAX_RESPONSE_BYTES,
    ) -> None:
        self._http = http
        self._target = target
        self._max_bytes = max_response_bytes
        self._headers = {
            "Accept": "application/json, text/event-stream",
            # An encoded reply is refused unread; see `_post`.
            "Accept-Encoding": "identity",
            "Content-Type": "application/json",
            "MCP-Protocol-Version": PROTOCOL_VERSION,
        }
        if token is not None:
            self._headers["Authorization"] = f"Bearer {token}"
        self._next_id = 1
        self.instructions: str | None = None
        """What the server's initialize answer says about using it, unread and unchecked."""

    async def _post(self, body: Mapping[str, object]) -> tuple[int, str, bytes]:
        request = self._http.build_request(
            "POST",
            self._target,
            content=json.dumps(body).encode(),
            headers=self._headers,
        )
        try:
            response = await self._http.send(request, stream=True, follow_redirects=False)
        except AddressRefusedError:
            raise McpCallError("address") from None
        except httpx.TimeoutException:
            raise McpCallError("timeout") from None
        except httpx.HTTPError:
            raise McpCallError("transport") from None
        try:
            if 300 <= response.status_code < 400:
                raise McpCallError("redirect")
            try:
                content = await read_bounded_response(response, limit=self._max_bytes)
            except httpx.TimeoutException:
                raise McpCallError("timeout") from None
            except httpx.HTTPError:
                raise McpCallError("transport") from None
            session = response.headers.get("mcp-session-id")
            if session is not None:
                if not (0 < len(session) <= 256 and session.isascii() and session.isprintable()):
                    raise McpCallError("protocol")
                self._headers["Mcp-Session-Id"] = session
            return (
                response.status_code,
                response.headers.get("content-type", ""),
                content,
            )
        finally:
            await response.aclose()
            # A server's cookie never rides on the next request.
            self._http.cookies.clear()

    async def _rpc(self, method: str, params: Mapping[str, object]) -> dict[str, JsonValue]:
        request_id = self._next_id
        self._next_id += 1
        status, content_type, raw = await self._post(
            {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}
        )
        if status != 200:
            raise McpCallError("refused", status=status)
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            raise McpCallError("protocol") from None
        if content_type.startswith("text/event-stream"):
            replies = [
                message
                for message in _sse_messages(text)
                if isinstance(message, dict) and message.get("id") == request_id
            ]
            if len(replies) != 1:
                raise McpCallError("protocol")
            reply = replies[0]
        else:
            reply = strict_json(text)
        if not isinstance(reply, dict) or reply.get("id") != request_id or "error" in reply:
            raise McpCallError("protocol")
        result = reply.get("result")
        if not isinstance(result, dict):
            raise McpCallError("protocol")
        return result

    async def initialize(self) -> None:
        result = await self._rpc(
            "initialize",
            {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "daimon-watch", "version": "0"},
            },
        )
        instructions = result.get("instructions")
        self.instructions = instructions if isinstance(instructions, str) else None
        status, _, _ = await self._post({"jsonrpc": "2.0", "method": "notifications/initialized"})
        if status not in (200, 202, 204):
            raise McpCallError("refused", status=status)

    async def list_tools(self) -> tuple[dict[str, JsonValue], ...]:
        """Every tool the server lists, as sent; at most `MAX_CATALOGUE_PAGES` pages."""
        listed: list[dict[str, JsonValue]] = []
        names: set[str] = set()
        cursors: set[str] = set()
        cursor: str | None = None
        for _ in range(MAX_CATALOGUE_PAGES):
            result = await self._rpc("tools/list", {"cursor": cursor} if cursor else {})
            tools = result.get("tools")
            if not isinstance(tools, list):
                raise McpCallError("protocol")
            for tool in tools:
                name = tool.get("name") if isinstance(tool, dict) else None
                if not isinstance(tool, dict) or not isinstance(name, str) or name in names:
                    raise McpCallError("protocol")
                names.add(name)
                listed.append(tool)
            following = result.get("nextCursor")
            if following is None:
                return tuple(listed)
            if not isinstance(following, str) or not following or following in cursors:
                raise McpCallError("protocol")
            cursors.add(following)
            cursor = following
        raise McpCallError("too_large")

    async def call_tool_result(
        self, name: str, arguments: Mapping[str, JsonValue]
    ) -> dict[str, JsonValue]:
        """The `tools/call` result object as sent, for a relay to hand back unchanged."""
        return await self._rpc("tools/call", {"name": name, "arguments": dict(arguments)})

    async def call_tool(self, name: str, arguments: Mapping[str, JsonValue]) -> JsonValue:
        """The tool's result as `result_value` reads it."""
        return result_value(await self.call_tool_result(name, arguments))


def result_value(result: Mapping[str, JsonValue]) -> JsonValue:
    """What a `tools/call` result says: `structuredContent`, else its one text item (JSON when
    it parses). `isError` raises `McpCallError("tool_error")` with its first 500 characters."""
    content = result.get("content")
    if result.get("isError") is True:
        item = content[0] if isinstance(content, list) and content else None
        text = item.get("text") if isinstance(item, dict) else None
        raise McpCallError("tool_error", text=text[:500] if isinstance(text, str) else None)
    structured = result.get("structuredContent")
    if structured is not None:
        return structured
    if not isinstance(content, list) or len(content) != 1:
        raise McpCallError("protocol")
    item = content[0]
    if not isinstance(item, dict) or item.get("type") != "text":
        raise McpCallError("protocol")
    text = item.get("text")
    if not isinstance(text, str):
        raise McpCallError("protocol")
    try:
        return strict_json(text)
    except McpCallError:
        return text


def check_public_target(url: str) -> None:
    """Raise `McpCallError("address")` unless `url` is canonical, public https and plain."""
    try:
        assert_public_https_url(url, what="watch source")
        parts = urlsplit(url)
        host = parts.hostname
        _ = parts.port  # A malformed port raises ValueError here, not mid-request.
    except (McpUrlError, ValueError):
        raise McpCallError("address") from None
    if not host or not host.isascii() or parts.username or parts.password:
        raise McpCallError("address")


@asynccontextmanager
async def mcp_tool_session(
    url: str,
    token: str | None,
    *,
    resolve: Resolver = resolve_public_address,
    transport: httpx.AsyncBaseTransport | None = None,
    limits: Limits = WATCH_LIMITS,
) -> AsyncIterator[McpToolSession]:
    """An initialised session with `url`, sending `token` (if any) to that URL only.

    `url` must already be the canonical ASCII form the registry stores
    (`ascii_mcp_url`). `transport` and `resolve` exist for tests.
    """
    check_public_target(url)
    async with pinned_http_client(
        resolve=resolve, transport=transport, timeout=limits.timeout_s
    ) as http:
        session = McpToolSession(
            http, target=url, token=token, max_response_bytes=limits.max_response_bytes
        )
        await session.initialize()
        yield session
