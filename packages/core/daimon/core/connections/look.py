"""First contact with a server a person asked to connect: which sign-in it wants, and its tools.

Everything it answers is hostile input. It is dialled as `upstream` dials a member's address
(public https, one pinned address, no redirect), in a short time and with every answer capped;
nothing it says is acted on here.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Final
from urllib.parse import urlsplit

import httpx
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import Refused, SignIn
from daimon.core.connections.review import Listed, one_per_name, with_instructions
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.mcp_oauth.discovery import (
    McpOAuthDiscoveryError,
    discover_authorization_server,
    probe_mcp_server,
)
from daimon.core.mcp_oauth.handshake import match_preregistered_client
from daimon.core.mcp_oauth.urls import McpUrlError
from daimon.core.mcp_tool_call import (
    Limits,
    McpCallError,
    mcp_tool_session,
    pinned_http_client,
    read_bounded_response,
)

#: A chat turn, or a press, waits for this contact.
LIMITS: Final = Limits(1024 * 1024, 6.0)
_IN_ALL_S: Final = 8.0
_METADATA_BYTES: Final = 256 * 1024
_NOT_NAMES: Final = frozenset({"mcp", "api", "www"})

_WHY_NOT: Final = {
    "address": "Daimon may not reach this address. Use the server's public https address.",
    "redirect": "This address sends Daimon somewhere else. Ask for the server's own address.",
    "timeout": "The server did not answer in time. Check the address, or try again later.",
    "transport": "The server could not be reached. Check the address, or try again later.",
}
_NOT_MCP: Final = "No tools were found at this address. Check it with whoever runs the server."


@dataclass(frozen=True, slots=True)
class Looked:
    """The sign-in the server wants, with its tools where it wants none."""

    sign_in: SignIn
    listed: tuple[Listed, ...] = ()


def name_for(url: str) -> str:
    """A name for a server nobody named, from its host: `mcp.linear.app` is Linear."""
    host = urlsplit(url).hostname or url
    words = [word for word in host.split(".")[:-1] if word not in _NOT_NAMES]
    return (words[-1] if words else host).capitalize()


async def listing(deps: UpstreamDeps, url: str, token: str | None) -> tuple[Listed, ...]:
    """What the server lists for this credential. Raises `McpCallError`."""
    try:
        async with (
            asyncio.timeout(_IN_ALL_S),
            mcp_tool_session(
                url, token, resolve=deps.resolve, transport=deps.wire, limits=LIMITS
            ) as session,
        ):
            return with_instructions(one_per_name(await session.list_tools()), session.instructions)
    except TimeoutError:
        raise McpCallError("timeout") from None


class _Capped(httpx.AsyncBaseTransport):
    """Reads each answer whole, up to `_METADATA_BYTES`."""

    def __init__(self, wire: httpx.AsyncBaseTransport | None) -> None:
        self._wire = wire or httpx.AsyncHTTPTransport()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        # An encoded answer is refused unread (it could inflate past the cap), so ask for none.
        request.headers["Accept-Encoding"] = "identity"
        answer = await self._wire.handle_async_request(request)
        try:
            body = await read_bounded_response(answer, limit=_METADATA_BYTES)
        except McpCallError:
            raise httpx.TransportError("answer refused", request=request) from None
        finally:
            await answer.aclose()
        return httpx.Response(answer.status_code, headers=answer.headers, content=body)

    async def aclose(self) -> None:
        await self._wire.aclose()


async def _signs_people_in(deps: CallDeps, url: str) -> SignIn | Refused:
    """`person` where the server offers a sign-in Daimon can take a person through, `key` where a
    finished discovery found none. A server that did not answer is `Refused`, not a key."""
    try:
        async with (
            asyncio.timeout(_IN_ALL_S),
            pinned_http_client(
                resolve=deps.upstream.resolve,
                transport=_Capped(deps.upstream.wire),
                timeout=LIMITS.timeout_s,
            ) as http,
        ):
            probe = await probe_mcp_server(http, mcp_server_url=url)
            found = await discover_authorization_server(
                http, mcp_server_url=url, resource_metadata_url=probe.resource_metadata_url
            )
    except (TimeoutError, httpx.TimeoutException):
        return Refused(_WHY_NOT["timeout"])
    except httpx.HTTPError:
        return Refused(_WHY_NOT["transport"])
    except (McpOAuthDiscoveryError, McpUrlError):
        return "key"
    registers = (
        found.authorization_server.registration_endpoint is not None
        or match_preregistered_client(
            deps.settings.mcp_oauth.clients,
            mcp_server_url=url,
            authorization_server_url=found.authorization_server_url,
        )
        is not None
    )
    return "person" if registers else "key"


async def look(deps: CallDeps, url: str) -> Looked | Refused:
    """Ask the server itself: it lists its tools to anyone, or wants a person's sign-in, or else
    a key. `url` was checked by `requests.new_refusal`."""
    try:
        return Looked("none", await listing(deps.upstream, url, None))
    except McpCallError as err:
        if err.kind != "refused" or err.status not in (401, 403):
            return Refused(_WHY_NOT.get(err.kind, _NOT_MCP))
    sign_in = await _signs_people_in(deps, url)
    return sign_in if isinstance(sign_in, Refused) else Looked(sign_in)


__all__ = ["Looked", "listing", "look", "name_for"]
