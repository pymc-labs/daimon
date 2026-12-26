"""The few MCP Skills extension calls Daimon makes, over stateless Streamable HTTP.

The extension (`io.modelcontextprotocol/skills`) needs protocol revision
2026-07-28, whose requests carry their version, client info and capabilities
in `_meta` and mirror the method (and a read's URI) into headers; there is no
`initialize` and no MCP session. A server that answers `server/discover` with
anything else does not serve skills. Callers own the `httpx.AsyncClient` (no
redirects: the configured URL is the only authority).
"""

from __future__ import annotations

import base64
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Final

import httpx
from daimon.core.mcp_rpc import McpStatusError, rpc_result
from pydantic import JsonValue

PROTOCOL_VERSION: Final = "2026-07-28"
SKILLS_EXTENSION: Final = "io.modelcontextprotocol/skills"
CLIENT_INFO: Final[dict[str, JsonValue]] = {"name": "daimon", "version": "0"}
#: A `server/discover` answer, or every `skills/list` page together; a file read
#: gets its manifest size.
MAX_LISTING_BYTES: Final = 4 * 1024 * 1024
#: `skills/list` pages read before giving up on a server's listing.
MAX_PAGES: Final = 50
_HEADER_SAFE = frozenset(chr(c) for c in range(0x20, 0x7F))


@dataclass(frozen=True, slots=True)
class Endpoint:
    """One server as Daimon reaches it: its URL and the bearer token to send, if any (a
    client that signs each request sets its own)."""

    url: str
    bearer: str | None = None


def _header_value(value: str) -> str:
    """`value` as a header, in the transport's Base64 form when it is not plain ASCII."""
    plain = (
        value
        and set(value) <= _HEADER_SAFE
        and value == value.strip()
        and not (value.startswith("=?base64?") and value.endswith("?="))
    )
    if plain:
        return value
    return f"=?base64?{base64.b64encode(value.encode()).decode()}?="


def request_body(method: str, params: Mapping[str, JsonValue]) -> dict[str, JsonValue]:
    """A request carrying the per-request protocol fields the revision requires."""
    meta: dict[str, JsonValue] = {
        "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
        "io.modelcontextprotocol/clientInfo": CLIENT_INFO,
        "io.modelcontextprotocol/clientCapabilities": {"extensions": {SKILLS_EXTENSION: {}}},
    }
    return {
        "jsonrpc": "2.0",
        "id": uuid.uuid4().hex,
        "method": method,
        "params": {**params, "_meta": meta},
    }


def request_headers(endpoint: Endpoint, method: str, uri: str | None = None) -> dict[str, str]:
    headers = {
        "Accept": "application/json, text/event-stream",
        # Decoded size is what the byte caps count; a compressed body could blow past them.
        "Accept-Encoding": "identity",
    }
    if endpoint.bearer is not None:
        headers["Authorization"] = f"Bearer {endpoint.bearer}"
    headers |= {"MCP-Protocol-Version": PROTOCOL_VERSION, "Mcp-Method": method}
    if uri is not None:
        headers["Mcp-Name"] = _header_value(uri)
    return headers


async def _post(
    http: httpx.AsyncClient,
    endpoint: Endpoint,
    method: str,
    params: Mapping[str, JsonValue],
    *,
    max_bytes: int,
) -> tuple[dict[str, JsonValue], int]:
    body = request_body(method, params)
    uri = params.get("uri") if method == "resources/read" else None
    headers = request_headers(endpoint, method, uri if isinstance(uri, str) else None)
    async with http.stream("POST", endpoint.url, json=body, headers=headers) as response:
        if (
            response.status_code != 200
            or response.headers.get("content-encoding", "identity") != "identity"
        ):
            raise McpStatusError(response.status_code)
        content = bytearray()
        async for chunk in response.aiter_bytes():
            content += chunk
            if len(content) > max_bytes:
                raise McpStatusError(response.status_code)
        content_type = response.headers.get("content-type", "")
    result = rpc_result(bytes(content), content_type, body["id"])
    if result.get("resultType", "complete") != "complete":
        raise ValueError("MCP result is not complete")
    return result, len(content)


async def call(
    http: httpx.AsyncClient,
    endpoint: Endpoint,
    method: str,
    params: Mapping[str, JsonValue],
    *,
    max_bytes: int = MAX_LISTING_BYTES,
) -> dict[str, JsonValue]:
    """POST one request; return its complete `result`.

    Raises `McpStatusError` for a non-200 answer or one past `max_bytes`, and
    `ValueError` for an error or any result but a complete one.
    """
    result, _ = await _post(http, endpoint, method, params, max_bytes=max_bytes)
    return result


async def fetch_serves_skills(http: httpx.AsyncClient, endpoint: Endpoint) -> bool:
    """Whether the server speaks this revision and declares resources and the extension.

    A server of an earlier revision refuses the request (400, 404 or 405): it
    serves no skills, which is an answer, not a failure.
    """
    try:
        result = await call(http, endpoint, "server/discover", {})
    except McpStatusError as err:
        if err.status_code in (400, 404, 405):
            return False
        raise
    versions = result.get("supportedVersions")
    capabilities = result.get("capabilities")
    if not isinstance(versions, list) or not isinstance(capabilities, dict):
        raise ValueError("invalid server/discover result")
    extensions = capabilities.get("extensions")
    return (
        PROTOCOL_VERSION in versions
        and isinstance(capabilities.get("resources"), dict)
        and isinstance(extensions, dict)
        and isinstance(extensions.get(SKILLS_EXTENSION), dict)
    )


async def fetch_skill_listing(
    http: httpx.AsyncClient, endpoint: Endpoint, *, keep: Callable[[JsonValue], bool]
) -> tuple[JsonValue, ...]:
    """Walk `skills/list` to its last page, holding only the entries `keep` accepts.

    Every page together may take at most `MAX_LISTING_BYTES`.
    """
    kept: list[JsonValue] = []
    budget = MAX_LISTING_BYTES
    cursor: str | None = None
    seen: set[str] = set()
    for _ in range(MAX_PAGES):
        params: dict[str, JsonValue] = {"cursor": cursor} if cursor else {}
        result, size = await _post(http, endpoint, "skills/list", params, max_bytes=budget)
        budget -= size
        page = result.get("skills")
        if not isinstance(page, list):
            raise ValueError("invalid skills/list result")
        kept.extend(raw for raw in page if keep(raw))
        following = result.get("nextCursor")
        if not isinstance(following, str) or not following or following in seen:
            return tuple(kept)
        seen.add(following)
        cursor = following
    raise ValueError("skills/list has too many pages")


async def fetch_resource_listing(
    http: httpx.AsyncClient, endpoint: Endpoint
) -> tuple[tuple[str, str], ...]:
    """Every (name, URI) `resources/list` names, to its last page (at most `MAX_PAGES`).

    A server with no resources answers 400, 404 or 405: that is an empty list.
    """
    found: list[tuple[str, str]] = []
    budget = MAX_LISTING_BYTES
    cursor: str | None = None
    seen: set[str] = set()
    for _ in range(MAX_PAGES):
        params: dict[str, JsonValue] = {"cursor": cursor} if cursor else {}
        try:
            result, size = await _post(http, endpoint, "resources/list", params, max_bytes=budget)
        except McpStatusError as err:
            if err.status_code in (400, 404, 405):
                return tuple(found)
            raise
        budget -= size
        page = result.get("resources")
        if not isinstance(page, list):
            raise ValueError("invalid resources/list result")
        for item in page:
            if isinstance(item, dict) and isinstance(uri := item.get("uri"), str):
                name = item.get("name")
                found.append((name if isinstance(name, str) and name else uri, uri))
        following = result.get("nextCursor")
        if not isinstance(following, str) or not following or following in seen:
            return tuple(found)
        seen.add(following)
        cursor = following
    raise ValueError("resources/list has too many pages")


async def fetch_resource(
    http: httpx.AsyncClient, endpoint: Endpoint, uri: str, *, size: int
) -> bytes:
    """The raw bytes of the one text or blob content `resources/read` returns for `uri`.

    `size` is the manifest's: the answer may carry it base64-encoded and wrapped,
    never much more.
    """
    result = await call(
        http, endpoint, "resources/read", {"uri": uri}, max_bytes=2 * size + 64 * 1024
    )
    contents = result.get("contents")
    if not isinstance(contents, list):
        raise ValueError("invalid resources/read result")
    matching = [item for item in contents if isinstance(item, dict) and item.get("uri") == uri]
    if len(matching) != 1:
        raise ValueError("resources/read did not return the file")
    item = matching[0]
    text, blob = item.get("text"), item.get("blob")
    if isinstance(text, str) and blob is None:
        return text.encode()
    if isinstance(blob, str) and text is None:
        try:
            return base64.b64decode(blob, validate=True)
        except ValueError as err:
            raise ValueError("resources/read returned an invalid blob") from err
    raise ValueError("resources/read returned no content")
